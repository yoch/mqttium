//! Undecided session opens (ADR 0071): one prompt `ResolveAndFence` per
//! open, spent by the first deadline of the open (after
//! `OPEN_RESOLUTION_DELAY`) or by an undecided answer, whichever comes
//! first. A still-live client gets the authoritative CONNACK: 0x00 for a
//! committed open, Server unavailable for a fenced one. An open still
//! undecided at the CONNECT deadline is closed silently and reconciled in
//! the background, every later resolution after the full delay.
//!
//! The runtime is the real one, with its SQLite writer. A positive wait is
//! bounded by `PATIENCE`. That a CONNACK arrives at all shows it arrived
//! before the CONNECT deadline: a connection still pending then is closed
//! without one.
use super::*;

/// The connections of these cases are accepted at the product's instant:
/// the CONNECT deadline they meet is the product's own.
fn peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    super::accepted_peer(runtime)
}

/// `pump` with the timers of the owner: a due deadline is an input.
fn pump_timed(runtime: &mut Runtime<'_>) {
    runtime.due_deadlines().unwrap();
    pump(runtime);
}

#[track_caller]
fn until_timed(runtime: &mut Runtime<'_>, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(Instant::now() < deadline, "no bounded progress");
        pump_timed(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// Everything the client receives until its connection ends, serving the
/// runtime and its timers meanwhile.
fn received_until_closed(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> Vec<u8> {
    let deadline = Instant::now() + PATIENCE;
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let mut received = Vec::new();
    let mut buffer = [0u8; 64];
    loop {
        match client.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => received.extend_from_slice(&buffer[..read]),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                assert!(Instant::now() < deadline, "the connection stayed open");
                pump_timed(runtime);
            }
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
            Err(error) => panic!("{error}"),
        }
    }
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    received
}

/// The first frame the client receives, serving the runtime and its timers.
fn served_frame_timed(runtime: &mut Runtime<'_>, client: &mut TcpStream) -> (u8, Vec<u8>) {
    let deadline = Instant::now() + PATIENCE;
    let mut first = [0u8; 1];
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("peer closed before any frame byte arrived"),
            Ok(_) => break,
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                assert!(Instant::now() < deadline, "no frame arrived");
                pump_timed(runtime);
            }
            Err(err) => panic!("peek failed waiting for frame: {err:?}"),
        }
    }
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    read_frame(client)
}

/// The rows of the event file of `kind`.
fn events_of(directory: &Path, kind: &str) -> Vec<serde_json::Value> {
    std::fs::read_to_string(directory.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|row| row["kind"] == kind)
        .collect()
}

/// The resolutions the writer served for `operation`.
fn resolutions_of(directory: &Path, operation: OperationId) -> usize {
    let id = crate::events::operation(operation);
    events_of(directory, "store_resolved")
        .iter()
        .filter(|row| row["operation"] == id)
        .count()
}

/// Trigger 1: the answer of a committed open is lost. Its first deadline
/// resolves it once, and the still-live client is acknowledged (0x00)
/// before its CONNECT deadline. The lost answer, when it comes late,
/// changes nothing and asks for no other resolution.
#[test]
fn a_lost_open_answer_is_resolved_to_a_connack_before_the_connect_deadline() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"lost-answer"))
            .unwrap();
        let lost = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = lost.clone()
        else {
            panic!("the authentic committed open");
        };
        // The answer never reaches the owner.
        let (kind, body) = served_frame_timed(runtime, &mut client);
        assert_eq!((kind, &body[..2]), (0x20, &[0u8, 0][..]), "CONNACK 0x00");
        assert!(runtime.peers[&generation].connected);
        assert_eq!(resolutions_of(directory, operation), 1);
        relay_control_reply(runtime, lost);
        assert!(stays_silent(runtime, &mut client), "a CONNACK once");
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
        });
        assert_eq!(resolutions_of(directory, operation), 1, "no second probe");
    });
}

/// Trigger 2: an open the store answers undecided without writing it
/// (a failing medium) is resolved at once; the resolution fences it, and
/// the still-live client is refused with Server unavailable, 0x88 in MQTT
/// 5.0 and return code 3 in MQTT 3.1.1, Session Present 0, then closed.
#[cfg(feature = "test-hooks")]
#[test]
fn an_undecided_open_proved_fenced_is_refused_as_server_unavailable() {
    use codec::Version::{V5, V311};
    for (version, refusal) in [(V5, vec![0x20, 3, 0, 0x88, 0]), (V311, vec![0x20, 2, 0, 3])] {
        let controls = Directory::new();
        std::fs::write(controls.0.join("fail-next-session-open"), b"").unwrap();
        with_runtime_clock_hooks(
            128,
            Arc::new(crate::session_time::SystemClock::new().unwrap()),
            Hooks {
                directory: Some(controls.0.clone()),
                pause: vec![],
            },
            |runtime, directory| {
                let (generation, mut client) = peer(runtime);
                let connect = codec::Connect {
                    version,
                    ..connect_packet(b"fenced-open")
                };
                runtime.connect(generation, connect).unwrap();
                let received = received_until_closed(runtime, &mut client);
                assert_eq!(received, refusal, "{version:?}");
                assert!(!controls.0.join("fail-next-session-open").exists());
                let undecided = events_of(directory, "store_result_undecided");
                assert_eq!(undecided.len(), 1, "{undecided:?}");
                assert_eq!(undecided[0]["command_kind"], "SessionOpen");
                assert_eq!(undecided[0]["details"]["cause"], "failing_medium");
                let resolved = events_of(directory, "store_resolved");
                assert_eq!(resolved.len(), 1, "one prompt resolution: {resolved:?}");
                assert_eq!(resolved[0]["operation"], undecided[0]["operation"]);
                assert_eq!(resolved[0]["details"]["outcome"], "rejectedcertain");
                until_timed(runtime, |r| {
                    !r.owner.session_status().lifecycle_pending
                        && r.lifecycle_inflight.is_empty()
                        && r.sessions.is_empty()
                });
            },
        );
    }
}

/// An open that stays undecided (the medium keeps failing) is closed
/// silently at the CONNECT deadline, after one prompt resolution, recorded
/// as an undecided `Resolve`. Once the medium is back it is reconciled in
/// the background, after the full resolution delay.
#[cfg(feature = "test-hooks")]
#[test]
fn a_persistently_undecided_open_is_closed_silently_and_reconciled_later() {
    let controls = Directory::new();
    let failing = controls.0.join("failing-medium");
    std::fs::write(&failing, b"").unwrap();
    with_runtime_clock_hooks(
        128,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let (generation, mut client) = peer(runtime);
            runtime
                .connect(generation, connect_packet(b"undecided-open"))
                .unwrap();
            assert!(
                received_until_closed(runtime, &mut client).is_empty(),
                "closed without a CONNACK"
            );
            let undecided = events_of(directory, "store_result_undecided");
            let open = undecided
                .iter()
                .find(|row| row["command_kind"] == "SessionOpen")
                .expect("the undecided open is recorded");
            let resolve = undecided
                .iter()
                .find(|row| row["command_kind"] == "Resolve")
                .expect("the undecided resolution is recorded under its kind");
            assert_eq!(resolve["operation"], open["operation"]);
            assert_eq!(resolve["details"]["cause"], "resolution_undecided");
            assert_eq!(resolve["details"]["attempt_may_have_committed"], true);
            let probes = || {
                events_of(directory, "store_resolved")
                    .iter()
                    .filter(|row| row["operation"] == open["operation"])
                    .count()
            };
            assert_eq!(probes(), 1, "one prompt resolution before the close");
            assert!(runtime.owner.session_status().lifecycle_pending);
            std::fs::remove_file(&failing).unwrap();
            until_timed(runtime, |r| {
                !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
            });
            assert_eq!(
                probes(),
                2,
                "reconciled by the resolution after the full delay"
            );
            assert!(runtime.sessions.is_empty(), "the open was fenced");
            assert!(
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap()
                    .sessions
                    .is_empty()
            );
        },
    );
}

/// A burst of opens on a failing medium: every client is closed silently
/// at its CONNECT deadline, each open has at most one prompt resolution,
/// the lifecycle lane never holds more than its bound, and the undecided
/// records stay bounded per cause and kind. The bound of prompt
/// resolutions a failed group may ask for together is the owner's
/// (`PROMPT_OPEN_RESOLUTIONS`, pinned by the owner's tests): with test
/// hooks the writer serves the opens one by one, so no group fails here.
#[cfg(feature = "test-hooks")]
#[test]
fn a_burst_of_opens_on_a_failing_medium_stays_bounded() {
    const OPENS: usize = 16;
    let controls = Directory::new();
    let failing = controls.0.join("failing-medium");
    std::fs::write(&failing, b"").unwrap();
    with_runtime_clock_hooks(
        128,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let started = Instant::now();
            let mut clients = Vec::new();
            for n in 0..OPENS {
                let (generation, client) = peer(runtime);
                let name = format!("storm-{n}");
                runtime
                    .connect(generation, connect_packet(name.as_bytes()))
                    .unwrap();
                clients.push((generation, client));
            }
            let mut most_persist = 0;
            let mut most_resolve = 0;
            let deadline = Instant::now() + PATIENCE;
            while clients.iter().any(|(g, _)| runtime.peers.contains_key(g)) {
                assert!(Instant::now() < deadline, "the clients stayed open");
                pump_timed(runtime);
                let persist = runtime.lifecycle_inflight.len();
                let resolve = runtime.writer.lifecycle_resolve_pending();
                most_persist = most_persist.max(persist);
                most_resolve = most_resolve.max(resolve);
                thread::sleep(Duration::from_millis(1));
            }
            let seconds = started.elapsed().as_secs();
            for (_, client) in &mut clients {
                assert!(
                    received_until_closed(runtime, client).is_empty(),
                    "no CONNACK on an undecided open"
                );
            }
            assert!(most_persist <= LIFECYCLE_IN_FLIGHT, "{most_persist}");
            assert!(
                most_resolve <= LIFECYCLE_RESOLVE_IN_FLIGHT,
                "{most_resolve}"
            );
            let opens: std::collections::BTreeSet<String> =
                events_of(directory, "command_submitted")
                    .iter()
                    .filter(|row| row["details"]["action"] == "Open")
                    .map(|row| row["operation"].to_string())
                    .collect();
            assert_eq!(opens.len(), OPENS, "all opens must be recorded: {opens:?}");
            let resolved = events_of(directory, "store_resolved");
            let mut per_open = std::collections::BTreeMap::<String, usize>::new();
            for row in &resolved {
                *per_open.entry(row["operation"].to_string()).or_default() += 1;
            }
            assert!(
                !per_open.is_empty(),
                "at least one prompt probe must run during the failing-medium burst"
            );
            assert!(
                per_open.values().all(|count| *count == 1),
                "one prompt resolution per open before the full delay: {per_open:?}"
            );
            assert!(per_open.len() <= OPENS, "{per_open:?}");
            assert!(
                per_open.keys().all(|id| opens.contains(id)),
                "resolved operations must belong to submitted opens: {per_open:?} vs {opens:?}"
            );
            let undecided = events_of(directory, "store_result_undecided");
            let bound = 2 * (usize::try_from(seconds).unwrap() + 1);
            assert!(
                undecided.len() <= bound,
                "{} undecided records in {seconds} s: {undecided:?}",
                undecided.len()
            );
            assert!(
                undecided.len() < OPENS + resolved.len(),
                "the answers are not recorded one by one"
            );
            std::fs::remove_file(&failing).unwrap();
            until_timed(runtime, |r| {
                !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
            });
            assert!(runtime.sessions.is_empty(), "every open was fenced");
        },
    );
}

/// The topic of the Wills of the race tests.
const STATUS: &[u8] = b"atelier/sensor/status";

/// A connected subscriber of the Will topic, without a Keep Alive: it
/// sends nothing once subscribed, while a race runs through durable
/// commits and real deadlines that a loaded machine stretches past the
/// 15 s a Keep Alive of 10 s allows; its close would lose the Will.
fn will_watcher(runtime: &mut Runtime<'_>) -> TcpStream {
    let (watcher, mut watching) = super::peer(runtime);
    runtime
        .connect(
            watcher,
            codec::Connect {
                keep_alive: 0,
                ..connect_packet(b"will-watcher")
            },
        )
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut watching).0, 0x20);
    let mut subscribe = vec![0, 1, 0, 0, STATUS.len() as u8];
    subscribe.extend_from_slice(STATUS);
    subscribe.push(1);
    runtime.packet(watcher, 0x82, subscribe).unwrap();
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
    assert_eq!(read_frame(&mut watching).0, 0x90);
    watching
}

/// What both orderings of the Will race end with, once the open of the
/// first attachment (`opening`) committed after its connection closed
/// abnormally without a CONNACK: its Will is published once to the
/// watcher; a reconnection with the same Client Identifier and a Will of
/// its own is acknowledged once and keeps that Will armed; `late`, an
/// answer of the first open arriving now, sends nothing to anyone.
fn the_old_will_once_and_the_replacement_intact(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    watching: &mut TcpStream,
    opening: OperationId,
    late: Option<ControlResponse>,
    release: Option<&Path>,
) {
    let (kind, body) = served_frame_timed(runtime, watching);
    assert_eq!(kind & 0xf0, 0x30, "the Will is published");
    assert!(
        body.windows(b"offline-private".len())
            .any(|w| w == b"offline-private")
    );
    until_timed(runtime, |r| {
        !r.owner.session_status().lifecycle_pending && r.closing_inputs.is_empty()
    });

    let mut replacement = will_connect(b"will-racer", SessionExpiry::Never);
    // Silent once acknowledged, while the test serves the rest of the race.
    replacement.keep_alive = 0;
    if let Some(will) = replacement.will.as_mut() {
        will.payload = SharedBytes::copy_from(b"replacement-will", 32768).unwrap();
    }
    if let Some(release) = release {
        std::fs::write(release, b"").unwrap();
    }
    // The replacement's CONNECT deadline is not the race's: the harness's.
    let (new, mut new_client) = super::peer(runtime);
    runtime.connect(new, replacement).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(
        read_frame(&mut new_client).0,
        0x20,
        "the replacement's CONNACK"
    );
    if let Some(late) = late {
        relay_control_reply(runtime, late);
    }
    assert!(
        stays_silent(runtime, &mut new_client),
        "no late CONNACK on the replacement socket"
    );
    until_timed(runtime, |r| {
        !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
    });
    assert!(stays_silent(runtime, watching), "the Will once");
    assert!(runtime.peers[&new].connected);
    let state =
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
    let published: Vec<_> = state
        .operations
        .values()
        .filter_map(|row| match row.decision {
            mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished {
                will, ..
            }) => Some(will),
            _ => None,
        })
        .collect();
    assert_eq!(published, [opening], "one Will, of the first attachment");
    assert_eq!(state.wills.len(), 1, "the replacement's Will stays armed");
    let replacement_session = runtime.peers[&new]
        .session
        .expect("replacement peer must hold its session");
    let (&will_id, intent) = state.wills.iter().next().expect("armed replacement Will");
    assert_ne!(
        will_id, opening,
        "armed Will must belong to the replacement attachment"
    );
    assert_eq!(intent.session, replacement_session);
    assert_eq!(intent.client_id.as_slice(), b"will-racer");
    assert_eq!(intent.spec.payload.as_slice(), b"replacement-will");
    assert_eq!(intent.state, mqttiumd_contract::will::WillState::Armed);
}

/// The Will race, first ordering (ADR 0071, ADR 0059): the Will open
/// commits before its connection closes. Its answer is lost, and that of
/// its prompt resolution arrives only after the CONNECT deadline closed
/// the client: no CONNACK, the Will of that attachment once, the
/// replacement and its Will intact.
#[test]
fn a_will_open_committed_before_its_connect_deadline_publishes_its_will_once() {
    with_runtime(128, |runtime, directory| {
        let mut watching = will_watcher(runtime);
        let (old, mut old_client) = peer(runtime);
        runtime
            .connect(old, will_connect(b"will-racer", SessionExpiry::Never))
            .unwrap();
        let lost = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation: opening,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = lost.clone()
        else {
            panic!("the authentic committed Will open");
        };
        // The open's first deadline submits its prompt resolution; the
        // writer's answer is held until the CONNECT deadline has passed.
        let deadline = Instant::now() + PATIENCE;
        while probes_submitted(directory, opening) == 0 {
            assert!(Instant::now() < deadline, "no prompt resolution");
            runtime.due_deadlines().unwrap();
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let resolved = next_control_reply(runtime);
        assert!(matches!(
            &resolved,
            ControlResponse::Lifecycle {
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                ..
            } if *operation == opening
        ));
        while runtime.peers.contains_key(&old) {
            assert!(Instant::now() < deadline, "the CONNECT deadline closes");
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            received_until_closed(runtime, &mut old_client).is_empty(),
            "closed silently"
        );
        relay_control_reply(runtime, resolved);
        the_old_will_once_and_the_replacement_intact(
            runtime,
            directory,
            &mut watching,
            opening,
            Some(lost),
            None,
        );
    });
}

/// The Will race, second ordering: the Will open is queued in the writer
/// (held before its commit) when its connection closes abnormally, and
/// commits after. Its prompt resolution, submitted meanwhile, waits behind
/// it and answers from its receipt. No CONNACK, the Will of that
/// attachment once, the replacement and its Will intact.
#[cfg(feature = "test-hooks")]
#[test]
fn a_will_open_committed_after_its_connection_closed_publishes_its_will_once() {
    const POINT: &str = "session.open.prepared";
    let controls = Directory::new();
    let release = controls.0.join(format!("release-{POINT}"));
    with_runtime_clock_hooks(
        128,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![POINT.to_owned()],
        },
        |runtime, directory| {
            let held = |directory: &Path| {
                events_of(directory, "barrier_hit")
                    .iter()
                    .filter(|row| row["details"]["point"] == POINT || row["point"] == POINT)
                    .count()
            };
            std::fs::write(&release, b"").unwrap();
            let mut watching = will_watcher(runtime);
            assert_eq!(held(directory), 1);
            assert!(!release.exists());

            let (old, old_client) = peer(runtime);
            runtime
                .connect(old, will_connect(b"will-racer", SessionExpiry::Never))
                .unwrap();
            until_timed(runtime, |_| held(directory) == 2);
            let opening = events_of(directory, "barrier_hit")
                .last()
                .map(|row| row["operation"].clone())
                .expect("the held open");
            // The client goes away abnormally while its open is held; the
            // prompt deadline of the open passes meanwhile.
            old_client.shutdown(std::net::Shutdown::Both).unwrap();
            drop(old_client);
            let closed = Instant::now();
            until_timed(runtime, |r| !r.peers.contains_key(&old));
            while closed.elapsed() < OPEN_RESOLUTION_DELAY * 2 {
                pump_timed(runtime);
                thread::sleep(Duration::from_millis(1));
            }
            std::fs::write(&release, b"").unwrap();
            assert!(
                runtime.owner.session_status().lifecycle_pending,
                "the open is still in flight"
            );
            let opening_id = until_open_committed(runtime, directory, &opening);
            the_old_will_once_and_the_replacement_intact(
                runtime,
                directory,
                &mut watching,
                opening_id,
                None,
                Some(&release),
            );
            let resolved: Vec<serde_json::Value> = events_of(directory, "store_resolved")
                .into_iter()
                .filter(|row| row["operation"] == opening)
                .collect();
            assert_eq!(resolved.len(), 1, "one prompt resolution: {resolved:?}");
            assert_eq!(
                resolved[0]["details"]["outcome"], "committed",
                "the resolution did not overtake the open it resolves"
            );
        },
    );
}

/// Waits until the open recorded as `opening` in the event file committed,
/// and returns its identity.
#[cfg(feature = "test-hooks")]
fn until_open_committed(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    opening: &serde_json::Value,
) -> OperationId {
    let mut found = None;
    let deadline = Instant::now() + PATIENCE;
    while found.is_none() {
        assert!(Instant::now() < deadline, "the held open never committed");
        pump_timed(runtime);
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        found = state
            .operations
            .keys()
            .copied()
            .find(|id| crate::events::operation(*id) == *opening);
        thread::sleep(Duration::from_millis(1));
    }
    found.unwrap()
}

/// Services preflight `WillBarrier` control replies so queued opens submit
/// their `Persist` commands, while intercepting and holding `Lifecycle`
/// replies in `held` without delivering them to the runtime. A reply held
/// is withheld: its permit returns at once, as the writer returns that of
/// an answer it withholds, and a relay of it later is a copy without one.
fn drain_barriers_holding_lifecycle(runtime: &mut Runtime<'_>, held: &mut Vec<ControlResponse>) {
    while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
        match response {
            ControlResponse::Lifecycle { .. } => held.push(response.clone()),
            other => runtime.apply_control_response(other).unwrap(),
        }
    }
}

/// Sixteen permanently missing `Persist` replies fill every Persist slot in
/// `lifecycle_inflight`. Reserved recovery capacity (`LIFECYCLE_RESOLVE_IN_FLIGHT`)
/// must still reconcile all sixteen opens, reclaim their superseded `Persist`
/// entries, admit a seventeenth open, and absorb late replies cleanly.
#[test]
fn sixteen_lost_open_replies_still_reconcile_and_admit_a_seventeenth_open() {
    const OPENS: usize = LIFECYCLE_IN_FLIGHT;
    with_runtime(128, |runtime, directory| {
        let mut clients = Vec::new();
        for n in 0..OPENS {
            let (generation, client) = peer(runtime);
            let name = format!("lost-all-{n}");
            runtime
                .connect(generation, connect_packet(name.as_bytes()))
                .unwrap();
            clients.push((generation, client));
        }
        // Drive preflight barriers and submission of all 16 Persist commands
        // while intercepting and holding all 16 authentic Persist replies.
        let mut lost_replies = Vec::with_capacity(OPENS);
        let deadline = Instant::now() + PATIENCE;
        while lost_replies.len() < OPENS {
            assert!(Instant::now() < deadline, "all 16 opens must submit");
            drain_barriers_holding_lifecycle(runtime, &mut lost_replies);
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        for reply in &lost_replies {
            assert!(matches!(
                reply,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                    ..
                }
            ));
        }
        assert_eq!(runtime.lifecycle_inflight.len(), OPENS);

        // Reserved recovery slots must reconcile every open and reclaim all 16
        // superseded Persist entries without deadlocking lifecycle_inflight.
        let mut max_resolves = 0usize;
        let deadline = Instant::now() + PATIENCE;
        while runtime.owner.session_status().lifecycle_pending
            || !runtime.lifecycle_inflight.is_empty()
        {
            assert!(Instant::now() < deadline, "all 16 opens must reconcile");
            pump_timed(runtime);
            max_resolves = max_resolves.max(runtime.writer.lifecycle_resolve_pending());
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            max_resolves <= LIFECYCLE_RESOLVE_IN_FLIGHT,
            "unanswered probes exceeded reserved capacity: {max_resolves}"
        );
        assert!(runtime.lifecycle_inflight.is_empty());

        // A seventeenth open must now be admitted cleanly.
        let (gen17, mut client17) = peer(runtime);
        runtime
            .connect(gen17, connect_packet(b"open-seventeenth"))
            .unwrap();
        let (kind, body) = served_frame_timed(runtime, &mut client17);
        assert_eq!((kind, &body[..2]), (0x20, &[0u8, 0][..]));
        assert!(runtime.peers[&gen17].connected);

        // The 16 dropped Persist replies arrive late: each reaches the owner,
        // agrees with what its resolution established, and changes nothing.
        // Withheld, they carry no permit: each takes the bounded duplicate
        // pool until the owner has absorbed it.
        for reply in lost_replies {
            relay_control_reply(runtime, reply);
            runtime.drain_inputs().unwrap();
        }
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.control_inputs.is_empty()
        });
        assert!(core_faults(directory).is_empty());
        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(state.sessions.len(), OPENS + 1);
    });
}

/// Four permanently lost probe replies must not pin recovery slots or stall
/// later opens or unrelated business deliveries: writer recovery credit
/// releases as soon as the writer finishes each probe, independent of whether
/// the lossy outcome reply is ever delivered.
#[test]
fn four_permanently_lost_probe_replies_do_not_starve_a_fifth_open_or_delivery() {
    const PROBED: usize = LIFECYCLE_RESOLVE_IN_FLIGHT;
    const OPENS: usize = PROBED + 1;
    with_runtime(128, |runtime, _| {
        // An unrelated subscriber + publisher pair to verify ordinary business
        // delivery keeps progressing cleanly.
        let (sub_gen, mut sub_client) = connected(runtime, b"unrelated-sub");
        runtime
            .packet(sub_gen, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        assert_eq!(served_frame_timed(runtime, &mut sub_client).0, 0x90);
        let (pub_gen, mut pub_client) = connected(runtime, b"unrelated-pub");

        let mut clients = Vec::new();
        for n in 0..OPENS {
            let (generation, client) = peer(runtime);
            let name = format!("lost-probe-{n}");
            runtime
                .connect(generation, connect_packet(name.as_bytes()))
                .unwrap();
            clients.push((generation, client));
        }
        // Intercept all 5 Persist replies.
        let mut raw_persists = Vec::with_capacity(OPENS);
        let deadline = Instant::now() + PATIENCE;
        while raw_persists.len() < OPENS {
            assert!(Instant::now() < deadline, "all 5 opens must submit");
            drain_barriers_holding_lifecycle(runtime, &mut raw_persists);
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let mut held_persists = std::collections::BTreeMap::new();
        for reply in raw_persists {
            let ControlResponse::Lifecycle { operation, .. } = reply else {
                panic!("expected lifecycle Persist reply");
            };
            held_persists.insert(operation, reply);
        }

        // Wait for the first 4 prompt probes to execute in the writer, then
        // drop all 4 probe replies permanently (never relaying them).
        let mut dropped_probes = Vec::with_capacity(PROBED);
        let deadline = Instant::now() + PATIENCE;
        while dropped_probes.len() < PROBED {
            assert!(Instant::now() < deadline, "4 prompt probes must execute");
            drain_barriers_holding_lifecycle(runtime, &mut dropped_probes);
            runtime.due_deadlines().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let probed_ops: Vec<OperationId> = dropped_probes
            .iter()
            .map(|reply| match reply {
                ControlResponse::Lifecycle { operation, .. } => *operation,
                _ => panic!("expected lifecycle probe reply"),
            })
            .collect();
        drop(dropped_probes); // Permanently lost!

        // Settle the 4 probed opens via their late Persist replies; the 5th
        // open still has no Persist reply and must resolve via its own probe.
        for op in probed_ops {
            let reply = held_persists.remove(&op).expect("held Persist");
            relay_control_reply(runtime, reply);
        }
        let (fifth_op, _lost_fifth_persist) = held_persists.into_iter().next().expect("fifth open");

        // Trigger the 5th open's resolution deadline AND send an unrelated
        // QoS 1 publish at the same time: both must progress without starving.
        for due in runtime.timers.values_mut() {
            *due = Instant::now();
        }
        runtime.packet(pub_gen, 0x32, publish_body(7)).unwrap();

        let (puback_kind, _) = served_frame_timed(runtime, &mut pub_client);
        assert_eq!(puback_kind, 0x40, "unrelated QoS 1 publish must progress");
        let (deliver_kind, _) = served_frame_timed(runtime, &mut sub_client);
        assert_eq!(
            deliver_kind & 0xf0,
            0x30,
            "unrelated QoS 1 delivery must reach subscriber"
        );
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
        });
        assert!(
            clients.iter().all(|(g, _)| runtime.peers[g].connected),
            "fifth open ({fifth_op:?}) and first four opens must all settle cleanly"
        );
    });
}

/// When the writer actually holds four `ResolveAndFence` probes unfinished,
/// writer admission caps distinct probe effect IDs at `LIFECYCLE_RESOLVE_IN_FLIGHT`
/// (4) across BOTH late terminal `Persist` replies AND a second retry deadline
/// (never admitting 5 or 8 probes). Releasing one probe at the writer admits
/// the waiting fifth probe once its answer is read: the answer holds the
/// resolution permit reserved for it until its input is disposed of.
#[cfg(feature = "test-hooks")]
#[test]
fn held_writer_caps_distinct_probes_at_four_across_late_persists_and_retries() {
    const OPENS: usize = LIFECYCLE_RESOLVE_IN_FLIGHT * 2;
    let controls = Directory::new();
    let hold_file = controls.0.join("hold-lifecycle-resolve");
    let held_marker = controls.0.join("held-lifecycle-resolve");
    let release_one = controls.0.join("release-lifecycle-resolve");
    with_runtime_clock_hooks(
        128,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let mut clients = Vec::new();
            for n in 0..OPENS {
                let (generation, client) = peer(runtime);
                let name = format!("held-probe-{n}");
                runtime
                    .connect(generation, connect_packet(name.as_bytes()))
                    .unwrap();
                clients.push((generation, client));
            }
            // Intercept all 8 Persist replies before pausing ResolveAndFence.
            let mut raw_persists = Vec::with_capacity(OPENS);
            let deadline = Instant::now() + PATIENCE;
            while raw_persists.len() < OPENS {
                assert!(Instant::now() < deadline, "all 8 opens must submit");
                drain_barriers_holding_lifecycle(runtime, &mut raw_persists);
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            let mut held_persists = std::collections::BTreeMap::new();
            for reply in raw_persists {
                let ControlResponse::Lifecycle { operation, .. } = reply else {
                    panic!("expected lifecycle Persist reply");
                };
                held_persists.insert(operation, reply);
            }

            // Hold the writer on ResolveAndFence so all 4 probes stay genuinely
            // unfinished inside the writer / its control queue.
            std::fs::write(&hold_file, b"").unwrap();
            let hold_guard = RemoveOnDrop(hold_file.clone());
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            let deadline = Instant::now() + PATIENCE;
            while runtime.writer.lifecycle_resolve_pending() < LIFECYCLE_RESOLVE_IN_FLIGHT
                || !held_marker.exists()
            {
                assert!(
                    Instant::now() < deadline,
                    "4 probes must submit and first must pause in writer"
                );
                runtime.due_deadlines().unwrap();
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            let initial_probes = submitted_resolutions(directory);
            assert_eq!(initial_probes.len(), LIFECYCLE_RESOLVE_IN_FLIGHT);
            let probed_ops: std::collections::BTreeSet<OperationId> = held_persists
                .keys()
                .copied()
                .filter(|op| initial_probes.contains(&crate::events::operation(*op)))
                .collect();
            assert_eq!(probed_ops.len(), LIFECYCLE_RESOLVE_IN_FLIGHT);

            // Check 1 (second retry deadline while writer still holds all 4):
            // firing the 10 s retry timers must NOT admit retries 5..8.
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            runtime.due_deadlines().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            assert_eq!(
                runtime.writer.lifecycle_resolve_pending(),
                LIFECYCLE_RESOLVE_IN_FLIGHT
            );
            assert_eq!(
                submitted_resolutions(directory),
                initial_probes,
                "10 s retry must not admit extra probes while writer holds 4"
            );

            // Check 2 (late terminal Persist replies settle the 4 probed opens):
            // core `probing` drops to 0, yet writer admission still holds the
            // remaining opens' probes at 4 until the writer finishes one.
            for op in &probed_ops {
                let reply = held_persists.remove(op).expect("held Persist reply");
                relay_control_reply(runtime, reply);
            }
            runtime.drain_inputs().unwrap();
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            runtime.due_deadlines().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            assert_eq!(
                runtime.writer.lifecycle_resolve_pending(),
                LIFECYCLE_RESOLVE_IN_FLIGHT,
                "writer still holds all 4 unfinished probes"
            );
            // The four held probes hold every resolution permit: the fifth
            // open's probe is not emitted (it would wait in the outbox, ahead
            // of what returns the permits), its deadline is handed back.
            assert!(
                !runtime
                    .owner
                    .outbox()
                    .pending()
                    .any(|e| matches!(e.effect(), Effect::ResolveAndFence { .. })),
                "fifth open's probe must not be emitted while writer holds 4"
            );
            assert!(
                runtime
                    .control_inputs
                    .iter()
                    .any(|input| matches!(input, Input::Deadline { .. })),
                "fifth open's deadline must wait for a returned permit"
            );
            assert!(
                !runtime
                    .lifecycle_inflight
                    .values()
                    .any(|op| probed_ops.contains(op)),
                "terminal Persist replies returned their admission credit while writer credit stays 4"
            );

            // Check 3 (release 1 probe at writer): freeing one writer slot
            // admits exactly one waiting probe for an unsettled open.
            std::fs::write(&release_one, b"").unwrap();
            let deadline = Instant::now() + PATIENCE;
            let mut newly_admitted = Vec::new();
            while newly_admitted.is_empty() {
                assert!(
                    Instant::now() < deadline,
                    "releasing one held probe must admit the waiting fifth probe"
                );
                // The released probe's answer holds the room reserved for
                // it until it is read and disposed of.
                runtime.writer_results().unwrap();
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                newly_admitted = submitted_resolutions(directory).split_off(initial_probes.len());
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(newly_admitted.len(), 1);
            assert!(
                probed_ops
                    .iter()
                    .all(|op| crate::events::operation(*op) != newly_admitted[0]),
                "the admitted probe resolves an open not probed yet"
            );

            // Release the writer completely and drain all remaining opens.
            drop(hold_guard);
            assert!(!hold_file.exists());
            for reply in held_persists.into_values() {
                relay_control_reply(runtime, reply);
            }
            until_timed(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.lifecycle_inflight.is_empty()
                    && r.writer.lifecycle_resolve_pending() == 0
            });
        },
    );
}

/// A stale lifecycle `ResolveAndFence` held in the outbox behind blocked
/// business output stays classified as a lifecycle resolve (and is dropped
/// without hitting the business writer) even after >128 priority lifecycle
/// completions evict its operation from the bounded `Finished` ring.
#[cfg(feature = "test-hooks")]
#[test]
fn stale_lifecycle_probe_stays_off_business_lane_after_finished_ring_eviction() {
    let controls = Directory::new();
    let hold_probe = controls.0.join("hold-lifecycle-resolve");
    let held_probe = controls.0.join("held-lifecycle-resolve");
    with_runtime_sessions(
        512,
        200,
        TestWriter::Single(Arc::new(crate::session_time::SystemClock::new().unwrap())),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            // 1) Block ordinary `Outbox::dispatch` with a single queued
            // business Persist while keeping `inflight_route_ops` empty so
            // priority lifecycle controls continue unimpeded.
            let (pub_gen, _pub_client) = connected(runtime, b"evict-pub");
            let saved_in_flight = runtime.limits.in_flight;
            runtime.set_in_flight_limit(0);
            runtime.packet(pub_gen, 0x32, publish_body(1)).unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            assert!(
                runtime
                    .owner
                    .outbox()
                    .pending()
                    .any(|e| matches!(e.effect(), Effect::Persist { .. })),
                "a blocked business Persist must sit at the front of Outbox::dispatch"
            );

            // 2) Submit 5 opens with held Persist replies and hold the writer
            // on ResolveAndFence so the 5th open's probe waits in the outbox
            // behind the blocked business Persist and enters
            // `outbox_lifecycle_resolves`. The core is let emit it without
            // room for its answer (a probe that waits in the outbox).
            let _unbounded = UnboundedResolutions::on();
            let mut held_opens = Vec::new();
            for n in 0..5 {
                let (g, c) = peer(runtime);
                runtime
                    .connect(g, connect_packet(format!("evict-init-{n}").as_bytes()))
                    .unwrap();
                held_opens.push((g, c));
            }
            let mut raw = Vec::new();
            let deadline = Instant::now() + PATIENCE;
            while raw.len() < 5 {
                assert!(Instant::now() < deadline);
                drain_barriers_holding_lifecycle(runtime, &mut raw);
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            let mut by_op = std::collections::BTreeMap::new();
            for reply in raw {
                let ControlResponse::Lifecycle { operation, .. } = reply else {
                    panic!("expected Persist reply");
                };
                by_op.insert(operation, reply);
            }

            std::fs::write(&hold_probe, b"").unwrap();
            let hold_guard = RemoveOnDrop(hold_probe.clone());
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            let deadline = Instant::now() + PATIENCE;
            while runtime.writer.lifecycle_resolve_pending() < LIFECYCLE_RESOLVE_IN_FLIGHT
                || !held_probe.exists()
            {
                assert!(Instant::now() < deadline);
                runtime.due_deadlines().unwrap();
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            let submitted = submitted_resolutions(directory);
            let probed_ops: std::collections::BTreeSet<OperationId> = by_op
                .keys()
                .copied()
                .filter(|op| submitted.contains(&crate::events::operation(*op)))
                .collect();
            assert_eq!(probed_ops.len(), LIFECYCLE_RESOLVE_IN_FLIGHT);
            let unprobed_op = by_op
                .keys()
                .copied()
                .find(|op| !probed_ops.contains(op))
                .expect("5th open must remain unprobed while 4 probes fill the core cap");

            // Settle one probed open via its late Persist reply so the core
            // releases a probing slot while the writer still holds all 4
            // probes; the 5th open then emits ResolveAndFence into the outbox
            // and blocks on the writer-side cap behind the business Persist.
            let first_probed = *probed_ops.iter().next().unwrap();
            let first_reply = by_op.remove(&first_probed).unwrap();
            relay_control_reply(runtime, first_reply);
            runtime.drain_inputs().unwrap();
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            runtime.due_deadlines().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();

            let stale_effect_id = runtime
                .owner
                .outbox()
                .pending()
                .find_map(|e| match e.effect() {
                    Effect::ResolveAndFence { operation } if *operation == unprobed_op => {
                        Some(e.id())
                    }
                    _ => None,
                })
                .expect("5th lifecycle probe must wait in outbox behind blocked business Persist");
            let stale_op = unprobed_op;
            assert!(runtime.outbox_lifecycle_resolves.contains(&stale_effect_id));

            // 3) Settle `stale_op` and release probes while keeping ordinary
            // `Outbox::dispatch` blocked (`limits.in_flight == 0`): priority
            // lifecycle completions run via `dispatch_session_controls` and
            // evict `stale_op` from the 128-slot `finished` ring while
            // `stale_effect_id` stays trapped in Outbox behind the business Persist.
            let stale_reply = by_op.remove(&stale_op).unwrap();
            relay_control_reply(runtime, stale_reply);
            for reply in by_op.into_values() {
                relay_control_reply(runtime, reply);
            }
            drop(hold_guard);
            until_timed(runtime, |r| {
                !r.owner.session_status().lifecycle_pending
                    && r.lifecycle_inflight.is_empty()
                    && r.writer.lifecycle_resolve_pending() == 0
            });
            assert_eq!(
                resolutions_of(directory, stale_op),
                0,
                "unsubmitted 5th probe must have zero resolutions before outbox drains"
            );

            // 66 Open + Detach pairs of finite-expiry sessions (`SessionExpiry::After(60)`):
            // neither `Open` nor `Detach` mutates routes; 66 `CONNACK`s fit easily
            // inside the 128-slot outbox while 66 * 2 = 132 > 128 `Finished`
            // records evict `stale_op` from the bounded `finished` ring.
            for n in 0..66 {
                let name = format!("evict-churn-{n}");
                let (g, _c) = peer(runtime);
                let mut pkt = connect_packet(name.as_bytes());
                pkt.expiry = SessionExpiry::After(60);
                runtime.connect(g, pkt).unwrap();
                until_timed(runtime, |r| {
                    r.sessions.contains_key(name.as_bytes())
                        && !r.owner.session_status().lifecycle_pending
                        && r.lifecycle_inflight.is_empty()
                });
                runtime.close(g, "done").unwrap();
                until_timed(runtime, |r| {
                    !r.owner.session_status().lifecycle_pending
                        && r.lifecycle_inflight.is_empty()
                        && r.closing_inputs.is_empty()
                        && !r.peers.contains_key(&g)
                });
            }
            assert!(
                !runtime.owner.is_finished_operation(stale_op),
                "stale_op must have been evicted from the bounded finished ring"
            );
            assert!(
                runtime
                    .owner
                    .outbox()
                    .pending()
                    .any(|e| e.id() == stale_effect_id),
                "stale probe must still sit in outbox behind blocked business Persist"
            );

            // 4) Unblock ordinary business output: Outbox::dispatch now visits
            // `stale_effect_id` and must drop it via `outbox_lifecycle_resolves`
            // without sending it to the business writer.
            runtime.set_in_flight_limit(saved_in_flight);
            until_timed(runtime, |r| {
                r.inflight.is_empty() && r.owner.outbox().is_empty()
            });
            assert_eq!(
                resolutions_of(directory, stale_op),
                0,
                "stale lifecycle probe must never fall through to the business writer after finished eviction"
            );
            assert!(!runtime.outbox_lifecycle_resolves.contains(&stale_effect_id));
        },
    );
}

/// Same-ClientID reconnect started *while* the old Will open's reconciliation
/// is still in flight: the old socket receives zero bytes, the old attachment's
/// Will is published once, the replacement receives exactly one CONNACK, and
/// SQLite keeps only the replacement's armed Will (matching owner and payload).
#[test]
fn a_same_client_id_reconnect_during_will_open_reconciliation_keeps_replacement_will_intact() {
    with_runtime(128, |runtime, directory| {
        let mut watching = will_watcher(runtime);
        let (old, mut old_client) = peer(runtime);
        runtime
            .connect(old, will_connect(b"will-racer", SessionExpiry::Never))
            .unwrap();
        let lost = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation: opening,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = lost.clone()
        else {
            panic!("the authentic committed Will open");
        };
        let deadline = Instant::now() + PATIENCE;
        while probes_submitted(directory, opening) == 0 {
            assert!(Instant::now() < deadline, "no prompt resolution");
            runtime.due_deadlines().unwrap();
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let resolved = next_control_reply(runtime);
        assert!(matches!(
            &resolved,
            ControlResponse::Lifecycle {
                operation,
                reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                ..
            } if *operation == opening
        ));
        while runtime.peers.contains_key(&old) {
            assert!(Instant::now() < deadline, "the CONNECT deadline closes");
            runtime.connections().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            received_until_closed(runtime, &mut old_client).is_empty(),
            "old socket closed silently without CONNACK"
        );

        // Start the same-ClientID replacement *before* relaying `resolved`, so
        // the replacement connects while old reconciliation is still pending.
        let mut replacement = will_connect(b"will-racer", SessionExpiry::Never);
        // Silent once acknowledged, while the test serves the rest of the race.
        replacement.keep_alive = 0;
        if let Some(will) = replacement.will.as_mut() {
            will.payload = SharedBytes::copy_from(b"replacement-will", 32768).unwrap();
        }
        // The replacement waits for the old open's reconciliation, the
        // Will's commit and its own open: its CONNECT deadline is the
        // harness's, not the product's three seconds, which only the first
        // attachment's close is about.
        let (new, mut new_client) = super::peer(runtime);
        runtime.connect(new, replacement).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(
            runtime.owner.session_status().lifecycle_pending,
            "old open reconciliation is still pending"
        );
        assert!(
            !runtime.peers[&new].connected,
            "replacement waits while old open reconciles"
        );

        // Now complete reconciliation while the replacement is waiting.
        relay_control_reply(runtime, resolved);
        let (kind, body) = served_frame_timed(runtime, &mut watching);
        assert_eq!(kind & 0xf0, 0x30, "the old Will is published");
        assert!(
            body.windows(b"offline-private".len())
                .any(|w| w == b"offline-private")
        );
        let (ack_kind, ack_body) = served_frame_timed(runtime, &mut new_client);
        assert_eq!(ack_kind, 0x20, "the replacement's CONNACK");
        assert_eq!(ack_body[1], 0x00, "replacement CONNACK success");

        // Late arrival of the dropped original Persist reply sends nothing.
        relay_control_reply(runtime, lost);
        assert!(
            stays_silent(runtime, &mut new_client),
            "no late CONNACK on the replacement socket"
        );
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.closing_inputs.is_empty()
        });
        assert!(stays_silent(runtime, &mut watching), "the old Will once");
        assert!(runtime.peers[&new].connected);

        let state =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        let published: Vec<_> = state
            .operations
            .values()
            .filter_map(|row| match row.decision {
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished {
                    will,
                    ..
                }) => Some(will),
                _ => None,
            })
            .collect();
        assert_eq!(published, [opening], "one Will, of the first attachment");
        assert_eq!(
            state.wills.len(),
            1,
            "only the replacement Will stays armed"
        );
        let replacement_session = runtime.peers[&new]
            .session
            .expect("replacement peer must hold its session");
        let (&will_id, intent) = state.wills.iter().next().expect("armed replacement Will");
        assert_ne!(will_id, opening);
        assert_eq!(intent.session, replacement_session);
        assert_eq!(intent.client_id.as_slice(), b"will-racer");
        assert_eq!(intent.spec.payload.as_slice(), b"replacement-will");
        assert_eq!(intent.state, mqttiumd_contract::will::WillState::Armed);
    });
}

/// The operations of the `ResolveAndFence` commands the runtime submitted,
/// in their order.
#[cfg(feature = "test-hooks")]
fn submitted_resolutions(directory: &Path) -> Vec<serde_json::Value> {
    events_of(directory, "command_submitted")
        .into_iter()
        .filter(|row| row["details"]["action"] == "Resolve")
        .map(|row| row["operation"].clone())
        .collect()
}

/// The `ResolveAndFence` commands the runtime submitted for `operation`.
fn probes_submitted(directory: &Path, operation: OperationId) -> usize {
    let id = crate::events::operation(operation);
    events_of(directory, "command_submitted")
        .iter()
        .filter(|row| row["details"]["action"] == "Resolve" && row["operation"] == id)
        .count()
}

/// Fires the deadlines of the owner once and serves its inputs, without
/// its connections, until the writer answers one more lifecycle command.
/// The answer is kept in `held` and returned; nothing applies it.
fn next_held_answer(runtime: &mut Runtime<'_>, held: &mut Vec<ControlResponse>) -> ControlResponse {
    let before = held.len();
    let deadline = Instant::now() + PATIENCE;
    while runtime.timers.is_empty() {
        assert!(Instant::now() < deadline, "no deadline armed");
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
    // Once: the deadline the resolution arms must not fire as well.
    for due in runtime.timers.values_mut() {
        *due = Instant::now();
    }
    while held.len() == before {
        assert!(Instant::now() < deadline, "no resolution was answered");
        runtime.due_deadlines().unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        drain_barriers_holding_lifecycle(runtime, held);
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(held.len(), before + 1, "one answer per resolution");
    held[before].clone()
}

/// `relay_control_reply` that hands back what collecting the answer
/// returned instead of unwrapping it.
fn relayed_control_reply(
    runtime: &mut Runtime<'_>,
    response: ControlResponse,
) -> Result<(), crate::writer::Failure> {
    let (sender, receiver) = crate::wake::bounded(crate::writer::CONTROL_QUEUE);
    let original = std::mem::replace(
        &mut runtime.writer.threaded_mut().control_receiver,
        receiver,
    );
    sender.send(response).unwrap();
    let result = runtime.writer_results();
    runtime.writer.threaded_mut().control_receiver = original;
    result
}

/// The `core_fault` rows of the event file.
fn core_faults(directory: &Path) -> Vec<serde_json::Value> {
    events_of(directory, "core_fault")
}

/// An open whose answer is lost and whose every resolution is answered
/// only after two newer ones were submitted is still resolved. The owner
/// retains its latest resolutions and its landmarks, the resolutions whose
/// rank is a power of two (`owner::Answers`, invariant I3); the runtime
/// keeps none of them and hands every answer to the owner, which judges
/// it. The answer of the first resolution, a landmark, arrives after the
/// third was submitted and resolves the open; the later answers and the
/// lost one change nothing.
#[test]
fn an_open_whose_resolutions_are_answered_two_late_is_still_resolved() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"two-late"))
            .unwrap();
        let lost = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = lost.clone()
        else {
            panic!("the authentic committed open");
        };
        let mut held = Vec::new();
        let mut resolutions = 0usize;
        while runtime.owner.lifecycle_operation_is_live(operation) && resolutions < 8 {
            let answer = next_held_answer(runtime, &mut held);
            assert!(
                matches!(
                    answer,
                    ControlResponse::Lifecycle {
                        operation: answered,
                        reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                        ..
                    } if answered == operation
                ),
                "a resolution of the committed open answers from its receipt"
            );
            resolutions += 1;
            if resolutions >= 3 {
                relay_control_reply(runtime, held[resolutions - 3].clone());
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
            }
        }
        assert!(
            !runtime.owner.lifecycle_operation_is_live(operation),
            "the open stayed unresolved after {resolutions} resolutions, each answered two later"
        );
        assert_eq!(resolutions, 3, "the first answer, a landmark, resolves it");
        assert_eq!(probes_submitted(directory, operation), 3);
        // Connections were not served: the client is still pending, and
        // gets its acknowledgement.
        let (kind, body) = read_frame(&mut client);
        assert_eq!((kind, &body[..2]), (0x20, &[0u8, 0][..]), "CONNACK 0x00");
        for answer in held.drain(1..) {
            relay_control_reply(runtime, answer);
        }
        relay_control_reply(runtime, lost);
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending && r.lifecycle_inflight.is_empty()
        });
        assert!(stays_silent(runtime, &mut client), "a CONNACK once");
        assert!(runtime.peers[&generation].connected);
        assert!(core_faults(directory).is_empty());
        assert_eq!(probes_submitted(directory, operation), 3);
    });
}

/// A late answer that contradicts the outcome the owner applied is a
/// fault, not a stale answer to drop: the open commits on its own answer,
/// then the answer of its resolution, already submitted, says the open
/// was fenced. The runtime hands it to the owner, which stops on
/// `ContradictoryOutcome` (invariant I4).
#[test]
fn a_late_resolution_contradicting_a_committed_open_stops_the_owner() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"contradicted"))
            .unwrap();
        let answer = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = answer.clone()
        else {
            panic!("the authentic committed open");
        };
        let mut held = Vec::new();
        let ControlResponse::Lifecycle {
            effect: probe,
            operation: probed,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = next_held_answer(runtime, &mut held)
        else {
            panic!("the resolution answers from the receipt");
        };
        assert_eq!(probed, operation);
        relay_control_reply(runtime, answer);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(runtime.owner.is_finished_operation(operation));
        let (kind, body) = read_frame(&mut client);
        assert_eq!((kind, &body[..2]), (0x20, &[0u8, 0][..]), "CONNACK 0x00");
        assert!(core_faults(directory).is_empty());

        let failure = relayed_control_reply(
            runtime,
            ControlResponse::Lifecycle {
                effect: probe,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                    mqttiumd_contract::outcome::RejectReason::Fenced,
                )),
                permit: crate::writer::ReplyPermit::none(),
            },
        )
        .and_then(|()| runtime.drain_inputs())
        .expect_err("a contradictory late answer stops the owner");
        assert_eq!(failure.code, "core_fault");
        let faults = core_faults(directory);
        assert_eq!(faults.len(), 1, "{faults:?}");
        assert!(
            faults[0]["details"]["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("ContradictoryOutcome")),
            "{faults:?}"
        );
    });
}

/// An identical late answer is absorbed: the answer of a resolution that
/// agrees with the committed open, then a second copy of the open's own
/// answer, reach the owner and change nothing. No fault, no second
/// CONNACK, the same owner state.
#[test]
fn identical_late_answers_of_a_committed_open_change_nothing() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, connect_packet(b"duplicated"))
            .unwrap();
        let answer = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = answer.clone()
        else {
            panic!("the authentic committed open");
        };
        let mut held = Vec::new();
        let probe_answer = next_held_answer(runtime, &mut held);
        relay_control_reply(runtime, answer.clone());
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(runtime.owner.is_finished_operation(operation));
        let (kind, body) = read_frame(&mut client);
        assert_eq!((kind, &body[..2]), (0x20, &[0u8, 0][..]), "CONNACK 0x00");
        until_timed(runtime, |r| {
            !r.owner.session_status().lifecycle_pending
                && r.lifecycle_inflight.is_empty()
                && r.peers[&generation].connected
        });
        let status = runtime.owner.session_status();
        let sessions = runtime.sessions.len();

        relay_control_reply(runtime, probe_answer);
        relay_control_reply(runtime, answer);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(stays_silent(runtime, &mut client), "a CONNACK once");
        assert_eq!(runtime.owner.session_status(), status);
        assert_eq!(runtime.sessions.len(), sessions);
        assert!(runtime.lifecycle_inflight.is_empty());
        assert!(runtime.peers[&generation].connected);
        assert!(core_faults(directory).is_empty());
        assert_eq!(probes_submitted(directory, operation), 1);
    });
}

/// Collects the writer's answers on its ordinary lane (Will pages
/// included) while its control lane answers wait for the caller.
fn business_results(runtime: &mut Runtime<'_>) {
    let (_sender, receiver) = crate::wake::bounded(crate::writer::CONTROL_QUEUE);
    let control = std::mem::replace(
        &mut runtime.writer.threaded_mut().control_receiver,
        receiver,
    );
    let result = runtime.writer_results();
    runtime.writer.threaded_mut().control_receiver = control;
    result.unwrap();
}

/// The ordinary inputs waking a session's work.
fn work_wakes(runtime: &Runtime<'_>) -> usize {
    runtime
        .inputs
        .iter()
        .filter(|input| matches!(input, Input::WorkAvailable { .. }))
        .count()
}

/// A stale answer moves no work, even for a live flight: only a transition
/// the owner applies may wake business work. An open's answer is lost and
/// five resolutions are issued; the answer of the third, no longer
/// retained once the fourth and fifth exist (`owner::Answers`), reaches
/// the owner while the open is still live and is absorbed. A publication
/// really waits meanwhile for the one exchange credit, which a held write
/// receipt keeps: the stale answer must neither count as credit progress
/// nor retry it, nor wake any session. Nor must the open's own answer,
/// relayed after a retained resolution settled the open.
#[test]
fn a_stale_answer_of_a_live_flight_moves_no_work() {
    with_runtime(1, |runtime, directory| {
        // A real waiter: the second QoS 1 publication needs the only
        // exchange credit, which returns with the first PUBACK's write
        // receipt, held here.
        let (publisher, _publishing) = connected(runtime, b"stale-waiter");
        let (_receipts, lane) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
        let _real = std::mem::replace(
            &mut runtime.peers.get_mut(&publisher).unwrap().io.written,
            lane.into(),
        );
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b't', 0, id, 0, b'v'])
                .unwrap();
        }
        until(runtime, |r| {
            business_packets(&r.deferred_inputs, publisher) == 1
                && r.capacity_waiters == 1
                && r.inflight.is_empty()
        });

        let (opening, _opening_client) = peer(runtime);
        runtime
            .connect(opening, connect_packet(b"stale-ranks"))
            .unwrap();
        let lost = next_control_reply(runtime);
        let ControlResponse::Lifecycle {
            operation,
            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
            ..
        } = lost.clone()
        else {
            panic!("the authentic committed open");
        };
        let mut held = Vec::new();
        for _ in 0..5 {
            next_held_answer(runtime, &mut held);
        }
        until(runtime, |r| {
            r.control_inputs.is_empty() && r.deferred_retries == 0 && r.inflight.is_empty()
        });
        assert!(runtime.owner.lifecycle_operation_is_live(operation));
        assert_eq!(business_packets(&runtime.deferred_inputs, publisher), 1);
        assert_eq!(runtime.capacity_waiters, 1);
        // Any later credit progress reads a later clock.
        thread::sleep(Duration::from_millis(2));
        let credit = runtime.credit_progress;
        let wakes = work_wakes(runtime);

        let stale = held[2].clone();
        relay_control_reply(runtime, stale);
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(
            runtime.owner.lifecycle_operation_is_live(operation),
            "the third resolution is no longer retained: its answer is absorbed"
        );
        assert_eq!(runtime.credit_progress, credit, "no credit progress");
        assert_eq!(runtime.deferred_retries, 0, "no deferred packet retried");
        assert_eq!(business_packets(&runtime.deferred_inputs, publisher), 1);
        assert_eq!(runtime.capacity_waiters, 1);
        assert_eq!(work_wakes(runtime), wakes, "no session woken");

        // The fifth, retained, settles the open; the lost answer of the
        // open itself is then absorbed as well.
        relay_control_reply(runtime, held[4].clone());
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        assert!(!runtime.owner.lifecycle_operation_is_live(operation));
        until(runtime, |r| {
            r.control_inputs.is_empty() && r.deferred_retries == 0 && r.inflight.is_empty()
        });
        thread::sleep(Duration::from_millis(2));
        let credit = runtime.credit_progress;
        let wakes = work_wakes(runtime);
        relay_control_reply(runtime, lost);
        runtime.drain_inputs().unwrap();
        assert_eq!(runtime.credit_progress, credit, "no credit progress");
        assert_eq!(runtime.deferred_retries, 0, "no deferred packet retried");
        assert_eq!(business_packets(&runtime.deferred_inputs, publisher), 1);
        assert_eq!(work_wakes(runtime), wakes, "no session woken");
        assert!(core_faults(directory).is_empty());
    });
}

/// A late copy of the answer that published a Will is absorbed and moves
/// no Will work: the Will cursor stays where it is (no discovery asked
/// for, no Will page read) and no session is woken.
#[test]
fn a_late_answer_of_a_published_will_moves_no_will_work() {
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(generation, will_connect(b"late-will", SessionExpiry::Never))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.close(generation, "keep_alive").unwrap();
        // The Will flight's own answer is kept back.
        let mut late = None;
        let deadline = Instant::now() + PATIENCE;
        while late.is_none() {
            assert!(Instant::now() < deadline, "no Will was published");
            business_results(runtime);
            runtime.connections().unwrap();
            runtime.discover_work();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
                match response {
                    ControlResponse::Lifecycle {
                        reply:
                            StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished {
                                ..
                            })),
                        ..
                    } if late.is_none() => late = Some(response),
                    other => runtime.apply_control_response(other).unwrap(),
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        let late = late.unwrap();
        let ControlResponse::Lifecycle {
            operation: will, ..
        } = &late
        else {
            unreachable!("matched above");
        };
        let will = *will;
        assert!(runtime.owner.will_operation_is_live(will));
        // Its resolution publishes it from the receipt and settles it.
        for due in runtime.timers.values_mut() {
            *due = Instant::now();
        }
        until_timed(runtime, |r| !r.owner.will_operation_is_live(will));
        until_timed(runtime, |r| {
            r.control_inputs.is_empty()
                && r.will_reads.is_none()
                && !r.owner.will_status().admission_pending
                && !r.owner.session_status().lifecycle_pending
        });

        let wakes = work_wakes(runtime);
        let status = runtime.owner.will_status();
        relay_control_reply(runtime, late);
        runtime.drain_inputs().unwrap();
        assert_eq!(work_wakes(runtime), wakes, "no session woken");
        assert!(
            !runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::DiscoverWills)),
            "no Will discovery asked for"
        );
        assert!(runtime.will_reads.is_none(), "no Will page read");
        assert_eq!(runtime.owner.will_status(), status);
        assert!(core_faults(directory).is_empty());
    });
}

/// Serves the runtime until the writer answers the live Will flight with a
/// reply `wanted` selects, and keeps that answer back: every other control
/// answer is applied.
#[cfg(feature = "test-hooks")]
fn withheld_will_answer(
    runtime: &mut Runtime<'_>,
    wanted: impl Fn(&StoreReply) -> bool,
) -> ControlResponse {
    let deadline = Instant::now() + PATIENCE;
    loop {
        assert!(Instant::now() < deadline, "no Will was answered");
        business_results(runtime);
        runtime.connections().unwrap();
        runtime.discover_work();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
            match response {
                ControlResponse::Lifecycle {
                    operation,
                    ref reply,
                    ..
                } if runtime.owner.will_operation_is_live(operation) && wanted(reply) => {
                    return response;
                }
                other => runtime.apply_control_response(other).unwrap(),
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// A committed Will wakes the sessions even when its duplicate is absorbed
/// in a drain nested in the step that applied it. The authentic
/// `WillPublished` answer and a copy of it wait in the control lane. The
/// dispatch that follows the step of the first closes an unrelated
/// connection whose publication frame is not written yet; that close
/// drains the inputs again, so the copy is stepped, and absorbed, before
/// the step of the first is finished. The idle watcher must still receive
/// the Will, with no further traffic.
#[cfg(feature = "test-hooks")]
#[test]
fn a_will_wake_survives_a_nested_drain_that_absorbs_its_duplicate() {
    with_runtime(128, |runtime, directory| {
        // The idle watcher, without Keep Alive: it sends nothing more.
        let (watcher, mut watching) = peer(runtime);
        runtime
            .connect(
                watcher,
                codec::Connect {
                    keep_alive: 0,
                    ..connect_packet(b"idle-watcher")
                },
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut watching).0, 0x20);
        let mut subscribe = vec![0, 1, 0, 0, STATUS.len() as u8];
        subscribe.extend_from_slice(STATUS);
        subscribe.push(1);
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut watching).0, 0x90);

        // The unrelated connection: a publication to itself whose write
        // receipt is held, so its frame stays unwritten.
        let (other, mut other_client) = connected(runtime, b"unrelated");
        runtime
            .packet(other, 0x82, vec![0, 1, 0, 0, 1, b'u', 1])
            .unwrap();
        until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
        assert_eq!(read_frame(&mut other_client).0, 0x90);
        let (_receipts, lane) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
        let _real = std::mem::replace(
            &mut runtime.peers.get_mut(&other).unwrap().io.written,
            lane.into(),
        );
        runtime
            .packet(other, 0x32, vec![0, 1, b'u', 0, 1, 0, b'v'])
            .unwrap();
        until(runtime, |r| {
            r.frames.values().any(|frame| {
                frame.connection.generation == other && frame.kind == FrameKind::Publish
            })
        });

        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(b"nested-will", SessionExpiry::Never),
            )
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client).0, 0x20);
        runtime.close(generation, "keep_alive").unwrap();
        let published = withheld_will_answer(runtime, |reply| {
            matches!(
                reply,
                StoreReply::Outcome(StoreOutcome::Committed(CommitFacts::WillPublished { .. }))
            )
        });
        let ControlResponse::Lifecycle {
            operation: will, ..
        } = published
        else {
            unreachable!("a Lifecycle answer");
        };
        until(runtime, |r| {
            r.control_inputs.is_empty() && r.inflight.is_empty() && r.inputs.is_empty()
        });
        assert!(runtime.owner.will_operation_is_live(will));

        // The close the next dispatch carries out.
        assert!(runtime.peers[&other].closing().is_none());
        runtime.sink_close.push((other, "protocol_error"));
        relay_control_reply(runtime, published.clone());
        relay_control_reply(runtime, published);
        assert_eq!(runtime.control_inputs.len(), 2, "the answer and its copy");
        runtime.drain_inputs().unwrap();
        assert!(!runtime.owner.will_operation_is_live(will));
        assert!(
            runtime
                .peers
                .get(&other)
                .is_none_or(|peer| peer.closing().is_some()),
            "the unrelated connection is closing"
        );
        assert!(
            !runtime
                .control_inputs
                .iter()
                .any(|input| matches!(input, Input::StoreResult { .. })),
            "both answers were stepped"
        );

        // Served, with no timer and no traffic: only a wake delivers it.
        let (kind, body) = served_frame(runtime, &mut watching);
        assert_eq!(kind & 0xf0, 0x30, "the Will is delivered");
        assert!(
            body.windows(b"offline-private".len())
                .any(|w| w == b"offline-private")
        );
        assert!(core_faults(directory).is_empty());
    });
}

/// A repeated undecided answer of a Will that is already undecided changes
/// nothing, so it moves no work: with a publication really waiting for
/// the one exchange credit (held by a write receipt), the second copy is
/// no credit progress and retries no deferred packet. The answer is the
/// writer's own: the store's answer to the Will's publication withheld.
#[cfg(feature = "test-hooks")]
#[test]
fn a_repeated_undecided_answer_of_a_will_is_no_credit_progress() {
    let controls = Directory::new();
    with_runtime_clock_hooks(
        1,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let (publisher, _publishing) = connected(runtime, b"undecided-waiter");
            let (_receipts, lane) = std::sync::mpsc::sync_channel(net::WRITTEN_SLOTS);
            let _real = std::mem::replace(
                &mut runtime.peers.get_mut(&publisher).unwrap().io.written,
                lane.into(),
            );
            for id in 1..=2u8 {
                runtime
                    .packet(publisher, 0x32, vec![0, 1, b't', 0, id, 0, b'v'])
                    .unwrap();
            }
            until(runtime, |r| {
                business_packets(&r.deferred_inputs, publisher) == 1
                    && r.capacity_waiters == 1
                    && r.inflight.is_empty()
            });

            let (generation, mut client) = peer(runtime);
            runtime
                .connect(
                    generation,
                    will_connect(b"undecided-will", SessionExpiry::Never),
                )
                .unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);
            std::fs::write(controls.0.join("drop-next-will-admission-result"), b"").unwrap();
            runtime.close(generation, "keep_alive").unwrap();
            let undecided = withheld_will_answer(runtime, |reply| {
                matches!(reply, StoreReply::Outcome(StoreOutcome::PendingOrUnknown))
            });
            let ControlResponse::Lifecycle {
                operation: will, ..
            } = undecided
            else {
                unreachable!("a Lifecycle answer");
            };

            // The first copy makes the Will undecided.
            relay_control_reply(runtime, undecided.clone());
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            until(runtime, |r| {
                r.control_inputs.is_empty() && r.deferred_retries == 0 && r.inflight.is_empty()
            });
            assert!(runtime.owner.will_operation_is_live(will));
            assert_eq!(business_packets(&runtime.deferred_inputs, publisher), 1);
            assert_eq!(runtime.capacity_waiters, 1);
            // Any later credit progress reads a later clock.
            thread::sleep(Duration::from_millis(2));
            let credit = runtime.credit_progress;
            let status = runtime.owner.will_status();
            let dispatch = runtime.owner.will_dispatch();

            relay_control_reply(runtime, undecided);
            runtime.drain_inputs().unwrap();
            assert!(runtime.owner.will_operation_is_live(will));
            assert_eq!(runtime.owner.will_status(), status);
            assert_eq!(runtime.owner.will_dispatch(), dispatch);
            assert_eq!(runtime.credit_progress, credit, "no credit progress");
            assert_eq!(runtime.deferred_retries, 0, "no deferred packet retried");
            assert_eq!(business_packets(&runtime.deferred_inputs, publisher), 1);
            assert_eq!(runtime.capacity_waiters, 1);
            assert!(core_faults(directory).is_empty());
        },
    );
}

/// Shutdown hears every lifecycle answer before it calls itself complete.
/// A late `Persist` answer settles a detach while the writer still
/// executes its resolution; nothing else is left to do. Shutdown must not
/// declare completion before that resolution's answer reached the owner:
/// here the answer contradicts the detach, and the owner stops on it.
#[cfg(feature = "test-hooks")]
#[test]
fn a_resolution_answered_across_shutdown_reaches_the_owner() {
    let controls = Directory::new();
    let hold_file = controls.0.join("hold-lifecycle-resolve");
    let held_marker = controls.0.join("held-lifecycle-resolve");
    with_runtime_clock_hooks(
        128,
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        Hooks {
            directory: Some(controls.0.clone()),
            pause: vec![],
        },
        |runtime, directory| {
            let (generation, mut client) = peer(runtime);
            let mut connect = connect_packet(b"detach-across-shutdown");
            connect.expiry = SessionExpiry::After(60);
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20);

            // The detach's own answer is kept back.
            runtime.close(generation, "keep_alive").unwrap();
            let mut held = Vec::new();
            let deadline = Instant::now() + PATIENCE;
            while held.is_empty() {
                assert!(Instant::now() < deadline, "no detach was submitted");
                runtime.connections().unwrap();
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                drain_barriers_holding_lifecycle(runtime, &mut held);
                thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(held.len(), 1, "one lifecycle answer: the detach's");
            let answer = held.pop().unwrap();
            let ControlResponse::Lifecycle {
                effect: persisted,
                operation: detach,
                reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
                ..
            } = answer.clone()
            else {
                panic!("the authentic committed detach");
            };

            // Its resolution is submitted and held inside the writer.
            std::fs::write(&hold_file, b"").unwrap();
            let hold_guard = RemoveOnDrop(hold_file.clone());
            for due in runtime.timers.values_mut() {
                *due = Instant::now();
            }
            while runtime.writer.lifecycle_resolve_pending() == 0 || !held_marker.exists() {
                assert!(
                    Instant::now() < deadline,
                    "the resolution must reach the writer"
                );
                runtime.due_deadlines().unwrap();
                runtime.drain_inputs().unwrap();
                runtime.dispatch().unwrap();
                thread::sleep(Duration::from_millis(1));
            }
            assert!(probes_submitted(directory, detach) >= 1);
            relay_control_reply(runtime, answer);
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            assert!(!runtime.owner.session_status().lifecycle_pending);

            // Every writer answer passes a forwarder, which turns the
            // resolution's answer into a contradiction, and releases the
            // writer once shutdown has reached completion or a barrier.
            let (sender, receiver) = crate::wake::bounded(crate::writer::CONTROL_QUEUE);
            let original = std::mem::replace(
                &mut runtime.writer.threaded_mut().control_receiver,
                receiver,
            );
            let stop = Arc::new(AtomicBool::new(false));
            let events = directory.join("events.jsonl");
            let forwarder = {
                let stop = stop.clone();
                let hold_file = hold_file.clone();
                thread::spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        if hold_file.exists()
                            && std::fs::read_to_string(&events).is_ok_and(|text| {
                                text.contains("\"shutdown_control_barrier\"")
                                    || text.contains("\"session_shutdown_completed\"")
                            })
                        {
                            let _ = std::fs::remove_file(&hold_file);
                        }
                        while let Ok(response) = original.try_recv() {
                            let response = match response {
                                ControlResponse::Lifecycle {
                                    effect,
                                    operation,
                                    permit,
                                    ..
                                } if operation == detach && effect != persisted => {
                                    ControlResponse::Lifecycle {
                                        effect,
                                        operation,
                                        reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                                            mqttiumd_contract::outcome::RejectReason::Fenced,
                                        )),
                                        permit,
                                    }
                                }
                                other => other,
                            };
                            sender.send(response).unwrap();
                        }
                        thread::sleep(Duration::from_millis(1));
                    }
                    original
                })
            };
            let result = runtime.shutdown_sessions(PATIENCE);
            stop.store(true, Ordering::Release);
            runtime.writer.threaded_mut().control_receiver = forwarder.join().unwrap();
            drop(hold_guard);

            let failure = result.expect_err("the contradiction is heard before completion");
            assert_eq!(failure.code, "core_fault");
            let faults = core_faults(directory);
            assert_eq!(faults.len(), 1, "{faults:?}");
            assert!(
                faults[0]["details"]["code"]
                    .as_str()
                    .is_some_and(|code| code.starts_with("ContradictoryOutcome")),
                "{faults:?}"
            );
        },
    );
}

/// Lets the core of this thread emit resolutions without room for their
/// answers while it lives.
#[cfg(feature = "test-hooks")]
struct UnboundedResolutions;

#[cfg(feature = "test-hooks")]
impl UnboundedResolutions {
    fn on() -> Self {
        crate::runtime::RESOLUTIONS_UNBOUNDED.with(|u| u.set(true));
        Self
    }
}

#[cfg(feature = "test-hooks")]
impl Drop for UnboundedResolutions {
    fn drop(&mut self) {
        crate::runtime::RESOLUTIONS_UNBOUNDED.with(|u| u.set(false));
    }
}
