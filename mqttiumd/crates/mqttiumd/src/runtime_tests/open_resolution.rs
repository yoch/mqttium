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
    while client.peek(&mut first).is_err() {
        assert!(Instant::now() < deadline, "no frame arrived");
        pump_timed(runtime);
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
            let mut most = 0;
            let deadline = Instant::now() + PATIENCE;
            while clients.iter().any(|(g, _)| runtime.peers.contains_key(g)) {
                assert!(Instant::now() < deadline, "the clients stayed open");
                pump_timed(runtime);
                most = most.max(runtime.lifecycle_inflight.len());
                thread::sleep(Duration::from_millis(1));
            }
            let seconds = started.elapsed().as_secs();
            for (_, client) in &mut clients {
                assert!(
                    received_until_closed(runtime, client).is_empty(),
                    "no CONNACK on an undecided open"
                );
            }
            assert!(most <= LIFECYCLE_IN_FLIGHT, "{most}");
            let opens: std::collections::BTreeSet<String> =
                events_of(directory, "command_submitted")
                    .iter()
                    .filter(|row| row["details"]["action"] == "Open")
                    .map(|row| row["operation"].to_string())
                    .collect();
            let resolved = events_of(directory, "store_resolved");
            let mut per_open = std::collections::BTreeMap::<String, usize>::new();
            for row in &resolved {
                *per_open.entry(row["operation"].to_string()).or_default() += 1;
            }
            assert!(
                per_open.values().all(|count| *count == 1),
                "one prompt resolution per open before the full delay: {per_open:?}"
            );
            assert!(per_open.len() <= OPENS, "{per_open:?}");
            assert!(
                per_open
                    .keys()
                    .all(|id| opens.is_empty() || opens.contains(id))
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

/// A connected subscriber of the Will topic.
fn will_watcher(runtime: &mut Runtime<'_>) -> TcpStream {
    let (watcher, mut watching) = connected(runtime, b"will-watcher");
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
    if let Some(will) = replacement.will.as_mut() {
        will.payload = SharedBytes::copy_from(b"replacement-will", 32768).unwrap();
    }
    if let Some(release) = release {
        std::fs::write(release, b"").unwrap();
    }
    let (new, mut new_client) = peer(runtime);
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
        while runtime.lifecycle_inflight.len() < 2 {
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
