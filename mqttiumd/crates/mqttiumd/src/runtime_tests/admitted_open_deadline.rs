//! The CONNECT deadline reached while the broker still works on a CONNECT
//! it has taken, state by state: what the client reads, and what the
//! journal says. A CONNECT whose password check is still running at the
//! deadline is answered busy
//! (`check_deadline_busy::a_password_check_past_its_budget_is_answered_busy_then_closed`),
//! and so is one held by a policy reload
//! (`connect_take_budget::a_connect_held_by_a_reload_is_answered_busy_at_its_budget_from_the_take`).
//!
//! Every case takes its CONNECT on the coordinator's frozen clock, holds it
//! in its state past the budget from the take, and requires the connection
//! still open at the budget and ending one nanosecond later. A read time-out
//! is not a close: the client must read the end of the stream.
use super::reconcile_schedules::{journal_of, turns_until};
use super::*;
use mqttiumd_contract::outcome::RejectReason;
use std::net::Shutdown;

/// Where a taken CONNECT is when its deadline falls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// The Will lookup of its Client Identifier is in the writer's control
    /// lane, which the test holds: the writer has not read it.
    LookupQueued,
    /// The writer answered the Will lookup; the coordinator holds the
    /// answer (`hold_barrier_of`) and applies it only after the deadline.
    LookupAnswerHeld,
    /// The lookup answered, the session open waits in the lifecycle queue,
    /// which plans nothing (`hold_lifecycle_plan`): it is local to the
    /// coordinator.
    OpenQueued,
    /// A connection of the same Client Identifier was open at the CONNECT:
    /// its closure (the takeover) began then; the Will lookup of the new
    /// CONNECT is in the held control lane.
    TakeoverStarted,
    /// The owner took the open: a live lifecycle flight whose `Persist`
    /// stays in the owner's box (`hold_effects`).
    OpenTaken,
    /// The open's `Persist` is in the writer's control lane, which the
    /// test holds: offered to the writer, not yet read by it.
    OpenInWriterLane,
    /// The writer committed the open; its answer is intercepted before the
    /// coordinator reads it.
    OpenCommittedUnanswered,
}

/// What the client of a taken CONNECT reads at its deadline, by state and
/// protocol version: `None` is a close with no CONNACK, `Some(code)` one
/// CONNACK with that reason code (MQTT 5) or return code (MQTT 3.1.1) and
/// Session Present 0, then the close. Server busy is the answer only while
/// the broker can withdraw the attempt for certain: waiting for its Will
/// lookup or in the lifecycle queue, no takeover begun for it. From a
/// takeover begun, or once the owner or the writer holds the open, the open
/// may still commit, and the close is silent (record 0071).
const OWED_AT_THE_DEADLINE: [(State, codec::Version, Option<u8>); 14] = [
    (State::LookupQueued, codec::Version::V5, Some(0x89)),
    (State::LookupQueued, codec::Version::V311, Some(3)),
    (State::LookupAnswerHeld, codec::Version::V5, Some(0x89)),
    (State::LookupAnswerHeld, codec::Version::V311, Some(3)),
    (State::OpenQueued, codec::Version::V5, Some(0x89)),
    (State::OpenQueued, codec::Version::V311, Some(3)),
    (State::TakeoverStarted, codec::Version::V5, None),
    (State::TakeoverStarted, codec::Version::V311, None),
    (State::OpenTaken, codec::Version::V5, None),
    (State::OpenTaken, codec::Version::V311, None),
    (State::OpenInWriterLane, codec::Version::V5, None),
    (State::OpenInWriterLane, codec::Version::V311, None),
    (State::OpenCommittedUnanswered, codec::Version::V5, None),
    (State::OpenCommittedUnanswered, codec::Version::V311, None),
];

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some() || peer.closing().is_some())
}

/// The writer's control lane replaced by one the test holds; the
/// original is returned, and the held lane's receiver.
fn hold_control_lane(
    runtime: &mut Runtime<'_>,
) -> (
    crate::wake::Signalled<crate::writer::ControlRequest>,
    crate::wake::LaneReceiver<crate::writer::ControlRequest>,
) {
    let requests = crate::wake::Wake::new();
    let (held, lane) = crate::wake::signalled_with_space(
        crate::writer::CONTROL_QUEUE,
        &requests,
        &runtime.wake.clone(),
    );
    let writers = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
    (writers, lane)
}

/// Full turns at `clock` until `condition`.
#[track_caller]
fn served_until(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let patience = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(
            Instant::now() < patience,
            "{label}: the state was not reached"
        );
        runtime.turn_at(clock.now()).unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// Full turns until `condition`, the clock advanced 10 ms a turn while a
/// reload runs: its deferred pages wait for their retry on the clock.
#[track_caller]
fn served_through_reload(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let patience = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(
            Instant::now() < patience,
            "{label}: the state was not reached: {:?}",
            runtime.reload_pages()
        );
        runtime.turn_at(clock.now()).unwrap();
        thread::sleep(Duration::from_millis(1));
        if runtime.reload.event.is_some() || runtime.reload.pending.is_some() {
            clock.advance(Duration::from_millis(10));
        }
    }
}

/// Whether an open of `generation` waits in the lifecycle queue.
fn open_queued(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .lifecycle
        .all()
        .any(|w| w.connection == Some(generation) && lane::is_open(&w.input))
}

/// Everything the client reads until the end of its stream; a read
/// time-out fails.
fn read_to_end(client: &mut TcpStream, label: &str) -> Vec<u8> {
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut read = Vec::new();
    let mut buffer = [0u8; 64];
    loop {
        match client.read(&mut buffer) {
            Ok(0) => return read,
            Ok(n) => read.extend_from_slice(&buffer[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return read,
            Err(e) => panic!("{label}: the stream did not end: {e}"),
        }
    }
}

/// The one CONNACK a busy answer is, Session Present 0.
fn busy_connack(version: codec::Version, code: u8) -> Vec<u8> {
    match version {
        codec::Version::V5 => vec![0x20, 3, 0, code, 0],
        codec::Version::V311 => vec![0x20, 2, 0, code],
    }
}

/// The fixed cases of `state`, MQTT 5 and MQTT 3.1.1, each in a run of its
/// own.
fn at_the_deadline(state: State) {
    for (_, version, owed) in OWED_AT_THE_DEADLINE
        .into_iter()
        .filter(|(s, ..)| *s == state)
    {
        with_runtime(128, |runtime, directory| {
            one_case(runtime, directory, state, version, owed);
        });
    }
}

#[allow(clippy::too_many_lines)]
fn one_case(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    state: State,
    version: codec::Version,
    owed: Option<u8>,
) {
    let label = format!("{state:?}, {version:?}");
    let client_id = format!("deadline-{state:?}-{version:?}");
    let client_id = client_id.as_bytes();
    let clock = crate::mono::Frozen::at(Instant::now());
    let incumbent =
        (state == State::TakeoverStarted).then(|| connected_version(runtime, client_id, version));
    let (generation, mut client) = accepted_peer(runtime);
    let mut lane = None;
    if matches!(state, State::LookupQueued | State::TakeoverStarted) {
        lane = Some(hold_control_lane(runtime));
    }
    if matches!(
        state,
        State::LookupAnswerHeld | State::OpenQueued | State::OpenTaken | State::OpenInWriterLane
    ) {
        runtime.test_controls.hold_barrier_of = Some(generation);
    }
    runtime.test_controls.hold_lifecycle_plan = state == State::OpenQueued;
    let mut intercepted = Vec::new();
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let taken = clock.now();
        runtime
            .connect(
                generation,
                codec::Connect {
                    version,
                    ..connect_packet(client_id)
                },
            )
            .unwrap();
        let answer_held = |r: &Runtime<'_>| r.test_controls.held_barrier.is_some();
        match state {
            State::LookupQueued => served_until(runtime, &clock, &label, |r| {
                r.will_connects.contains_key(&generation)
                    && lane.as_ref().is_some_and(|(_, l)| l.ready_to_receive())
            }),
            State::TakeoverStarted => {
                let (old, _) = incumbent.as_ref().expect("an incumbent");
                let old = *old;
                served_until(runtime, &clock, &label, |r| {
                    !r.peers.contains_key(&old) && r.will_connects.contains_key(&generation)
                });
            }
            State::LookupAnswerHeld => served_until(runtime, &clock, &label, answer_held),
            State::OpenQueued | State::OpenTaken | State::OpenInWriterLane => {
                served_until(runtime, &clock, &label, answer_held);
                runtime.test_controls.hold_effects = state == State::OpenTaken;
                if state == State::OpenInWriterLane {
                    lane = Some(hold_control_lane(runtime));
                }
                let answer = runtime.test_controls.held_barrier.take().expect("held");
                runtime.apply_control_response(answer).unwrap();
                served_until(runtime, &clock, &label, |r| {
                    !r.will_connects.contains_key(&generation)
                        && match state {
                            State::OpenQueued => open_queued(r, generation),
                            State::OpenTaken => {
                                !open_queued(r, generation) && r.owner.lifecycle_count() == 1
                            }
                            _ => r.owner.lifecycle_op_for_connection(generation).is_some(),
                        }
                });
                if state == State::OpenInWriterLane {
                    // This generation's open, the `Persist` of its recorded
                    // operation, is what the held lane holds; taken from
                    // it, no writer reads it.
                    let operation = runtime
                        .owner
                        .lifecycle_op_for_connection(generation)
                        .expect("the open's operation");
                    let (_, held) = lane.as_ref().expect("a held lane");
                    let patience = Instant::now() + PATIENCE;
                    loop {
                        match held.try_recv() {
                            Ok(crate::writer::ControlRequest::Lifecycle(effect, _))
                                if matches!(effect.effect(), Effect::Persist { command }
                                    if command.recipe.operation() == operation) =>
                            {
                                break;
                            }
                            Ok(_) => {}
                            Err(_) => {
                                assert!(
                                    Instant::now() < patience,
                                    "{label}: the open's Persist is not in the lane"
                                );
                                runtime.turn_at(clock.now()).unwrap();
                                thread::sleep(Duration::from_millis(1));
                            }
                        }
                    }
                }
            }
            State::OpenCommittedUnanswered => {
                let patience = Instant::now() + PATIENCE;
                while intercepted.is_empty() {
                    assert!(Instant::now() < patience, "{label}: no committed open");
                    runtime.connections_at(clock.now()).unwrap();
                    runtime.drain_inputs().unwrap();
                    runtime.dispatch().unwrap();
                    while let Ok(response) =
                        runtime.writer.threaded_mut().control_receiver.try_recv()
                    {
                        // Only the answer for this generation's open, its
                        // recorded operation, is intercepted.
                        let mine = runtime.owner.lifecycle_op_for_connection(generation);
                        match response {
                            ControlResponse::Lifecycle { operation, .. }
                                if Some(operation) == mine =>
                            {
                                intercepted.push(response);
                            }
                            other => runtime.apply_control_response(other).unwrap(),
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    matches!(
                        intercepted[0],
                        ControlResponse::Lifecycle {
                            reply: StoreReply::Outcome(StoreOutcome::Committed(
                                CommitFacts::SessionLifecycle(
                                    mqttiumd_contract::session::SessionChange::Opened { .. }
                                )
                            )),
                            ..
                        }
                    ),
                    "{label}: the open did not commit"
                );
            }
        }
        assert!(
            !runtime.peers[&generation].connected,
            "{label}: connected before the deadline"
        );
        // The visits of the connections only: nothing else moves. A
        // takeover begun extends the budget once by the incumbent's
        // close-flush fallback.
        let ns = Duration::from_nanos(1);
        let budget = if state == State::TakeoverStarted {
            CONNECT_DEADLINE + CLOSE_FLUSH_FALLBACK
        } else {
            CONNECT_DEADLINE
        };
        for (at, closed) in [(taken + budget, false), (taken + budget + ns, true)] {
            clock.advance(at - clock.now());
            runtime.connections_at(clock.now()).unwrap();
            assert_eq!(
                ended(runtime, generation),
                closed,
                "{label}: {:?} after the take",
                at - taken
            );
        }
        // A busy answer leaves no copy of the attempt to go on.
        if owed.is_some() {
            assert!(
                !runtime.will_connects.contains_key(&generation)
                    && !open_queued(runtime, generation),
                "{label}: a copy of the attempt was left"
            );
        }
    }));
    // What was held is let go: a late lookup answer is applied, the
    // queue plans again, the box empties; a held lane's content is lost.
    runtime.test_controls.hold_lifecycle_plan = false;
    runtime.test_controls.hold_effects = false;
    runtime.test_controls.hold_barrier_of = None;
    if let Some((writers, _)) = lane {
        runtime.writer.threaded_mut().control_sender = writers;
    }
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
    if let Some(late) = runtime.test_controls.held_barrier.take() {
        runtime.apply_control_response(late).unwrap();
    }
    drop(intercepted);
    turns_until(
        runtime,
        || clock.now(),
        |r| !r.peers.contains_key(&generation),
    );
    let read = read_to_end(&mut client, &label);
    let expected = owed.map_or_else(Vec::new, |code| busy_connack(version, code));
    assert_eq!(read, expected, "{label}: what the client read");
    let key = generation.get().to_string();
    let mine = |kind: &str| {
        journal_of(directory, kind)
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect::<Vec<_>>()
    };
    // A busy answer is journalled as such and closes as answered busy; a
    // silent close is the CONNECT deadline's.
    let busy = mine("connect_busy");
    assert_eq!(busy.len(), usize::from(owed.is_some()), "{label}: {busy:?}");
    if owed.is_some() {
        let stage = if state == State::OpenQueued {
            "open_queued"
        } else {
            "will_lookup"
        };
        assert_eq!(busy[0]["details"]["stage"], stage, "{label}");
        assert!(busy[0]["details"]["client"].is_string(), "{label}");
    }
    let closed = mine("connection_closed");
    assert_eq!(closed.len(), 1, "{label}: {closed:?}");
    let code = if owed.is_some() {
        "server_busy"
    } else {
        "connect_deadline"
    };
    assert_eq!(closed[0]["details"]["code"], code, "{label}");
}

#[test]
fn a_connect_whose_will_lookup_is_queued_at_its_deadline() {
    at_the_deadline(State::LookupQueued);
}

#[test]
fn a_connect_whose_will_lookup_answer_is_held_at_its_deadline() {
    at_the_deadline(State::LookupAnswerHeld);
}

#[test]
fn a_connect_whose_open_waits_in_the_lifecycle_queue_at_its_deadline() {
    at_the_deadline(State::OpenQueued);
}

#[test]
fn a_connect_whose_takeover_began_at_its_deadline() {
    at_the_deadline(State::TakeoverStarted);
}

#[test]
fn a_connect_whose_open_the_owner_took_at_its_deadline() {
    at_the_deadline(State::OpenTaken);
}

#[test]
fn a_connect_whose_open_is_in_the_writer_lane_at_its_deadline() {
    at_the_deadline(State::OpenInWriterLane);
}

#[test]
fn a_connect_whose_open_committed_unanswered_at_its_deadline() {
    at_the_deadline(State::OpenCommittedUnanswered);
}

/// What the store holds of `client_id`'s sessions, and every route and
/// armed Will.
type Held = (
    Vec<mqttiumd_store_api::SessionRecord>,
    std::collections::BTreeMap<Vec<u8>, Vec<mqttiumd_store_api::RouteTarget>>,
    Vec<OperationId>,
    usize,
);

fn held_of(directory: &Path, client_id: &[u8]) -> Held {
    let state =
        mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
    let published = state
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { .. })
            )
        })
        .count();
    (
        state
            .sessions
            .values()
            .filter(|s| s.client_id == client_id)
            .cloned()
            .collect(),
        state.routes.clone(),
        state.wills.keys().copied().collect(),
        published,
    )
}

/// Until the lifecycle is quiet: nothing waits, nothing is live.
fn quiet(runtime: &Runtime<'_>) -> bool {
    runtime.lifecycle.is_empty()
        && runtime.owner.lifecycle_count() == 0
        && runtime.lifecycle_inflight.is_empty()
        && runtime.session_requests.is_empty()
}

/// An attempt answered busy at its deadline, withdrawn while it waited for
/// its Will lookup (its answer applied late) or in the lifecycle queue, is
/// as if it had never been made: its Clean Start and its Will, had it
/// opened, would have erased the stored session and armed a Will. After
/// it the store holds the stored session as it was (record, expiry,
/// subscriptions), no Will armed or published; a CONNECT of another
/// client taken during the attempt is acknowledged; the retry resumes the
/// stored session, Session Present 1.
fn a_withdrawn_attempt_changes_nothing(state: State) {
    for version in [codec::Version::V5, codec::Version::V311] {
        with_runtime(128, |runtime, directory| {
            let label = format!("{state:?}, {version:?}");
            let client_id = format!("withdrawn-{state:?}-{version:?}");
            let client_id = client_id.as_bytes();
            let clock = crate::mono::Frozen::at(Instant::now());
            // The stored session: one subscription, then a normal
            // DISCONNECT; it stays, detached, with no expiry.
            let (old, mut old_client) = connected_version(runtime, client_id, version);
            let topic = b"withdrawn/t";
            let mut subscribe = vec![0, 1];
            if version == codec::Version::V5 {
                subscribe.push(0);
            }
            subscribe.extend_from_slice(&[0, topic.len() as u8]);
            subscribe.extend_from_slice(topic);
            subscribe.push(1);
            runtime.packet(old, 0x82, subscribe).unwrap();
            assert_eq!(served_frame(runtime, &mut old_client).0, 0x90, "{label}");
            runtime.packet(old, 0xe0, Vec::new()).unwrap();
            served_until(runtime, &clock, &label, |r| {
                !r.peers.contains_key(&old) && quiet(r)
            });
            let before = held_of(directory, client_id);
            assert_eq!(before.0.len(), 1, "{label}: the stored session");
            assert!(!before.1.is_empty(), "{label}: its subscription");
            // The attempt: Clean Start and a Will.
            let (generation, mut client) = accepted_peer(runtime);
            runtime.test_controls.hold_barrier_of = Some(generation);
            let taken = clock.now();
            let mut attempt = will_connect(client_id, SessionExpiry::Never);
            attempt.version = version;
            attempt.clean_start = true;
            runtime.connect(generation, attempt).unwrap();
            served_until(runtime, &clock, &label, |r| {
                r.test_controls.held_barrier.is_some()
            });
            if state == State::OpenQueued {
                runtime.test_controls.hold_lifecycle_plan = true;
                let answer = runtime.test_controls.held_barrier.take().expect("held");
                runtime.apply_control_response(answer).unwrap();
                served_until(runtime, &clock, &label, |r| open_queued(r, generation));
            }
            // A neighbour taken two seconds later.
            clock.advance(Duration::from_secs(2));
            let (neighbour, mut neighbour_client) = accepted_peer(runtime);
            runtime
                .connect(
                    neighbour,
                    codec::Connect {
                        version,
                        ..connect_packet(b"withdrawn-neighbour")
                    },
                )
                .unwrap();
            clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
            runtime.connections_at(clock.now()).unwrap();
            assert!(
                runtime.peers[&generation].closing().is_some(),
                "{label}: not answered at its deadline"
            );
            assert!(
                !runtime.will_connects.contains_key(&generation)
                    && !open_queued(runtime, generation),
                "{label}: a copy of the attempt was left"
            );
            runtime.test_controls.hold_lifecycle_plan = false;
            runtime.test_controls.hold_barrier_of = None;
            if let Some(late) = runtime.test_controls.held_barrier.take() {
                runtime.apply_control_response(late).unwrap();
            }
            let (kind, body) = served_frame(runtime, &mut neighbour_client);
            assert_eq!(
                (kind, body.get(1)),
                (0x20, Some(&0)),
                "{label}: the neighbour"
            );
            served_until(runtime, &clock, &label, |r| {
                !r.peers.contains_key(&generation) && quiet(r)
            });
            assert_eq!(
                read_to_end(&mut client, &label),
                busy_connack(
                    version,
                    if version == codec::Version::V5 {
                        0x89
                    } else {
                        3
                    }
                ),
                "{label}: the attempt's client"
            );
            assert_eq!(held_of(directory, client_id), before, "{label}: the store");
            // The retry resumes the stored session.
            let (retry, mut retry_client) = accepted_peer(runtime);
            runtime
                .connect(
                    retry,
                    codec::Connect {
                        version,
                        ..connect_packet(client_id)
                    },
                )
                .unwrap();
            let (kind, body) = served_frame(runtime, &mut retry_client);
            assert_eq!(
                (kind, body.first(), body.get(1)),
                (0x20, Some(&1), Some(&0)),
                "{label}: the retry's CONNACK"
            );
        });
    }
}

#[test]
fn an_attempt_withdrawn_from_its_will_lookup_changes_nothing() {
    a_withdrawn_attempt_changes_nothing(State::LookupAnswerHeld);
}

#[test]
fn an_attempt_withdrawn_from_the_lifecycle_queue_changes_nothing() {
    a_withdrawn_attempt_changes_nothing(State::OpenQueued);
}

/// When the deadline of a CONNECT whose takeover began falls, relative to
/// a policy reload that held it.
#[derive(Clone, Copy, Debug)]
enum AfterReloadHold {
    /// The reload still holds it.
    StillHeld,
    /// The reload ended and admitted it again; the answer of its second
    /// Will lookup is held.
    SecondLookup,
}

/// A CONNECT closes a live incumbent of its Client Identifier (its takeover
/// begins), then a policy reload that keeps its principal's access holds
/// it. The incumbent's connection is gone: at the CONNECT's deadline its
/// attempt cannot be withdrawn as if nothing had been done, whether the
/// reload still holds it or ended and admitted it again. Its connection is
/// closed silently (`connect_deadline`), never answered busy, and its
/// session is not opened.
fn a_takeover_before_a_reload_hold_is_not_withdrawn(after: AfterReloadHold) {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = format!("{after:?}");
        let client_id = b"reload-takeover";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (incumbent, _incumbent_client) = peer(runtime);
        runtime
            .wait_for_credentials(incumbent, alice(client_id, codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&incumbent].connected
        });
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(successor);
        let taken = clock.now();
        runtime
            .wait_for_credentials(successor, alice(client_id, codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        // A reload that narrows alice's reading, and stalls.
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "{label}: no reload");
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        // A second lookup's answer is held too.
        runtime.test_controls.hold_barrier_of = Some(successor);
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, &label, |r| r.reload_holds(successor));
        if let AfterReloadHold::SecondLookup = after {
            // The store answers again: the reload's deferred page is sent
            // again after its pause, and the event ends. The writer is
            // waited for on the real clock; the virtual one moves only to a
            // retry instant (the page's, or the lookup's), well inside the
            // budget.
            runtime.reload.test_deferrals = 0;
            let patience = Instant::now() + PATIENCE;
            while runtime.reload.event.is_some() || runtime.test_controls.held_barrier.is_none() {
                assert!(
                    Instant::now() < patience && clock.now() < taken + CONNECT_DEADLINE / 2,
                    "{label}: the reload did not end: {:?}, waits for its lookup {:?}, \
                     its requests {}, closing {}",
                    runtime.reload_pages(),
                    runtime.will_connects.get(&successor).map(|p| p.awaiting),
                    runtime
                        .session_requests
                        .values()
                        .filter(|p| p.connection == successor)
                        .count(),
                    ended(runtime, successor)
                );
                runtime.turn_at(clock.now()).unwrap();
                let lookup_retry = runtime
                    .will_connects
                    .get(&successor)
                    .filter(|p| !p.awaiting)
                    .and_then(|p| p.retry_at)
                    .filter(|&at| at > clock.now());
                if runtime.reload_pages().is_some_and(|(.., retry)| retry) {
                    // The page's pause (`reload::PAGE_RETRY`).
                    clock.advance(Duration::from_millis(50));
                } else if let Some(at) = lookup_retry {
                    clock.advance(at - clock.now());
                } else {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            assert!(
                runtime.will_connects.contains_key(&successor),
                "{label}: not admitted again"
            );
        }
        // Its takeover began: the budget is extended once by the
        // incumbent's close-flush fallback.
        let budget = CONNECT_DEADLINE + CLOSE_FLUSH_FALLBACK;
        let ns = Duration::from_nanos(1);
        for (at, closed) in [(taken + budget, false), (taken + budget + ns, true)] {
            clock.advance(at - clock.now());
            runtime.connections_at(clock.now()).unwrap();
            assert_eq!(
                ended(runtime, successor),
                closed,
                "{label}: {:?} after the take",
                at - taken
            );
        }
        runtime.test_controls.hold_barrier_of = None;
        runtime.reload.test_deferrals = 0;
        if let Some(late) = runtime.test_controls.held_barrier.take() {
            runtime.apply_control_response(late).unwrap();
        }
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&successor) && r.reload.event.is_none() && quiet(r)
        });
        assert_eq!(
            read_to_end(&mut client, &label),
            Vec::<u8>::new(),
            "{label}: read"
        );
        let key = successor.get().to_string();
        let mine = |kind: &str| {
            journal_of(directory, kind)
                .into_iter()
                .filter(|r| r["connection"].as_str() == Some(key.as_str()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            mine("connect_busy"),
            Vec::<serde_json::Value>::new(),
            "{label}"
        );
        let closed = mine("connection_closed");
        assert_eq!(closed.len(), 1, "{label}: {closed:?}");
        assert_eq!(closed[0]["details"]["code"], "connect_deadline", "{label}");
    });
}

#[test]
fn a_takeover_before_a_reload_hold_is_closed_silently_while_held() {
    a_takeover_before_a_reload_hold_is_not_withdrawn(AfterReloadHold::StillHeld);
}

#[test]
fn a_takeover_before_a_reload_hold_is_closed_silently_at_its_second_lookup() {
    a_takeover_before_a_reload_hold_is_not_withdrawn(AfterReloadHold::SecondLookup);
}

/// A CONNECT answered busy while it waited for its Will lookup leaves the
/// session requests at once, before its refusal's flush ends: a second
/// CONNECT of the same Client Identifier, waiting behind it with less time
/// left than the refusal's flush may take (`CLOSE_FLUSH_FALLBACK`), has its
/// lookup sent by the next pump, before the first connection is visited
/// again (its refusal's flush held there), and is acknowledged before the
/// first lookup's late answer.
#[test]
fn a_withdrawn_attempt_does_not_hold_back_a_successor_of_its_client_id() {
    with_runtime(128, |runtime, _| {
        let label = "successor";
        let client_id = b"withdrawn-successor";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (first, first_client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(first);
        let taken = clock.now();
        runtime.connect(first, connect_packet(client_id)).unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        clock.advance(CONNECT_DEADLINE / 2);
        let (second, mut second_client) = accepted_peer(runtime);
        runtime.connect(second, connect_packet(client_id)).unwrap();
        for _ in 0..3 {
            runtime.turn_at(clock.now()).unwrap();
        }
        assert!(
            runtime.will_connects.contains_key(&second) && !runtime.peers[&second].connected,
            "{label}: the second CONNECT did not wait behind the first"
        );
        assert!(
            CONNECT_DEADLINE / 2 < CLOSE_FLUSH_FALLBACK,
            "the second CONNECT's time left at the first's deadline"
        );
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        // No settlement is due and a close input waits refused: the
        // withdrawal, alone, makes the settlement due and lets the refused
        // close be tried again.
        runtime.lifecycle_settle_due = false;
        runtime.closing_inputs.refuse_back(Input::ConnectionClosed {
            connection: ConnectionGeneration::new(u64::MAX - 1),
        });
        assert_eq!(runtime.closing_inputs.refused(), 1);
        runtime
            .peer_deadline_check(first, clock.now(), false, true)
            .unwrap();
        assert!(
            runtime.peers[&first].closing().is_some(),
            "{label}: the first was not answered at its deadline"
        );
        assert!(
            runtime.lifecycle_settle_due && runtime.closing_inputs.refused() == 0,
            "{label}: the withdrawal did not signal that closes may settle"
        );
        runtime.closing_inputs.retain(|_| false);
        // The refusal's flush is held: the first's connection is not
        // visited again. The next pump of the Will lookups sends the
        // second's.
        runtime.pump_will_connects().unwrap();
        assert!(
            runtime.will_connects[&second].awaiting,
            "{label}: the second's lookup waits for the first's retirement"
        );
        served_until(runtime, &clock, label, |r| {
            r.peers.get(&second).is_some_and(|peer| peer.connected)
        });
        assert!(
            runtime.test_controls.held_barrier.is_some(),
            "{label}: the first's late answer was read"
        );
        let (kind, body) = served_frame(runtime, &mut second_client);
        assert_eq!((kind, body.get(1)), (0x20, Some(&0)), "{label}: CONNACK");
        runtime.test_controls.hold_barrier_of = None;
        if let Some(late) = runtime.test_controls.held_barrier.take() {
            runtime.apply_control_response(late).unwrap();
        }
        drop(first_client);
    });
}

/// What advances a CONNECT after the turn's clock passed its budget.
#[derive(Clone, Copy, Debug)]
enum LateAdvance {
    /// The positive verdict of its password check, finished after the
    /// budget and read after it.
    Verdict,
    /// The end of the policy reload that held it, read after the budget.
    ReloadEnd,
}

/// The budget is a cutoff: a CONNECT of the ClientID of a live incumbent
/// whose deadline has passed is not advanced by what the turn past it
/// reads, its check's verdict or the end of the reload that held it. At
/// its deadline nothing was done for it: it is answered busy, and the
/// incumbent, never displaced, stays connected.
fn a_late_advance_does_not_displace_an_incumbent(advance: LateAdvance) {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = format!("{advance:?}");
        let client_id = b"late-advance";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (incumbent, mut incumbent_client) = peer(runtime);
        runtime
            .wait_for_credentials(incumbent, alice(client_id, codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&incumbent].connected
        });
        assert_eq!(
            read_frame(&mut incumbent_client).1.get(1),
            Some(&0),
            "{label}: the incumbent's CONNACK"
        );
        let clock = crate::mono::Frozen::at(Instant::now());
        if let LateAdvance::ReloadEnd = advance {
            runtime.reload.test_deferrals = u32::MAX;
            write_config_of(
                directory,
                &[ALICE],
                Some("user alice\ntopic read nothing/#\n"),
            );
            runtime.reload.request.raise();
            runtime.reload_if_asked().unwrap();
            assert!(runtime.reload.event.is_some(), "{label}: no reload");
        }
        let (successor, mut client) = accepted_peer(runtime);
        let taken = clock.now();
        let hashed = runtime.auth.pool_counts().0;
        runtime
            .wait_for_credentials(successor, alice(client_id, codec::Version::V5))
            .unwrap();
        // Its check finishes on the workers, unread.
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == hashed {
            assert!(Instant::now() < patience, "{label}: the check did not run");
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(50));
        if let LateAdvance::ReloadEnd = advance {
            // The verdict read inside the budget: the reload holds it.
            served_until(runtime, &clock, &label, |r| r.reload_holds(successor));
        }
        assert!(
            !ended(runtime, incumbent) && !ended(runtime, successor),
            "{label}: decided before the deadline"
        );
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        if let LateAdvance::ReloadEnd = advance {
            // The store answers again: the reload may end in the turn past
            // the deadline, which expires the CONNECT first.
            runtime.reload.test_deferrals = 0;
            thread::sleep(Duration::from_millis(50));
        }
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, successor),
            "{label}: the successor is still pending past its deadline"
        );
        assert!(
            runtime.peers.get(&incumbent).is_some_and(|p| p.connected)
                && !ended(runtime, incumbent),
            "{label}: the incumbent was displaced"
        );
        runtime.reload.test_deferrals = 0;
        served_through_reload(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&successor) && r.reload.event.is_none()
        });
        assert_eq!(
            read_to_end(&mut client, &label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the successor's answer"
        );
        assert!(
            runtime.peers.get(&incumbent).is_some_and(|p| p.connected),
            "{label}: the incumbent was displaced"
        );
    });
}

#[test]
fn a_verdict_read_past_the_deadline_does_not_displace_an_incumbent() {
    a_late_advance_does_not_displace_an_incumbent(LateAdvance::Verdict);
}

#[test]
fn a_reload_end_read_past_the_deadline_does_not_displace_an_incumbent() {
    a_late_advance_does_not_displace_an_incumbent(LateAdvance::ReloadEnd);
}

/// Where the committed open's answer, in hand in the deadline's turn, is
/// stepped in that turn.
#[derive(Clone, Copy, Debug)]
enum AnswerOrder {
    /// The turn's own order, after its expiry.
    Turn,
    /// A drain nested in the turn's expiry (a TLS connection's close
    /// decided first) steps it while the CONNECT's close is latched.
    NestedDrainFirst,
}

/// A CONNECT with a persistent session (600 s) and a Will whose open
/// committed, its answer read only in the turn past its deadline: one rule
/// whatever the order inside that turn. It is not answered a success: its
/// connection is closed silently (`connect_deadline`) and its open
/// reconciled, the session detached with its expiry running and the Will
/// published once.
fn a_committed_answer_past_the_deadline(order: AnswerOrder) {
    with_runtime(128, |runtime, directory| {
        let label = format!("{order:?}");
        let client_id = b"committed-late";
        let clock = crate::mono::Frozen::at(Instant::now());
        let draining = matches!(order, AnswerOrder::NestedDrainFirst)
            .then(|| tls_draining_peer(runtime, directory, &clock, &label));
        clock.advance(Duration::from_millis(1));
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        let answer = intercept_open_answer(runtime, &clock, &label, generation);
        runtime.apply_control_response(answer).unwrap();
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended by the turn");
        if let Some((_, _, late)) = draining {
            runtime.apply_control_response(late).unwrap();
        }
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&generation) && quiet(r) && held_of(directory, client_id).3 > 0
        });
        assert_eq!(
            read_to_end(&mut client, &label),
            Vec::<u8>::new(),
            "{label}: read"
        );
        assert_eq!(
            closed_codes(directory, generation),
            vec!["connect_deadline"],
            "{label}"
        );
        let (sessions, _, _, published) = held_of(directory, client_id);
        assert!(
            sessions.len() == 1
                && sessions[0].detached.is_some()
                && sessions[0].expiry == SessionExpiry::After(600)
                && published == 1,
            "{label}: not reconciled: {sessions:?}, {published} published"
        );
    });
}

#[test]
fn a_committed_answer_read_past_the_deadline_in_the_turn_order() {
    a_committed_answer_past_the_deadline(AnswerOrder::Turn);
}

#[test]
fn a_committed_answer_read_past_the_deadline_by_a_nested_drain() {
    a_committed_answer_past_the_deadline(AnswerOrder::NestedDrainFirst);
}

/// A reload read by the turn past the budget of a CONNECT that waits for
/// the Will lookup of its ClientID, its user removed by the new file: the
/// turn expires the CONNECT first (busy, withdrawn from its lookup), and
/// the file, read after, neither refuses nor closes it.
#[test]
fn a_fresh_reload_does_not_close_a_connect_past_its_budget() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "fresh reload";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(generation);
        let taken = clock.now();
        runtime
            .wait_for_credentials(generation, alice(b"fresh-reload", codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.test_controls.hold_barrier_of = None;
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended by the turn");
        // The lookup's answer, read after, is ignored.
        if let Some(late) = runtime.test_controls.held_barrier.take() {
            runtime.apply_control_response(late).unwrap();
        }
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation)
        });
        assert_eq!(
            read_to_end(&mut client, label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the CONNECT's answer"
        );
        let key = generation.get().to_string();
        let busy: Vec<_> = journal_of(directory, "connect_busy")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert_eq!(busy.len(), 1, "{label}: {busy:?}");
        assert_eq!(busy[0]["details"]["stage"], "will_lookup", "{label}");
    });
}

fn connect_packet_expiring_at(client_id: &[u8], seconds: u32) -> codec::Connect {
    codec::Connect {
        clean_start: false,
        expiry: SessionExpiry::After(seconds),
        ..connect_packet(client_id)
    }
}

// ---- The table of the CONNECT budget ---------------------------------

/// Where a taken CONNECT is at the start of the turn its budget ends in:
/// the rows of the table of the CONNECT budget, each held with the real
/// structures of the runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Row {
    /// 1. Its password check queued, the workers held.
    CheckQueued,
    /// 2. Its password check running on a worker.
    CheckRunning,
    /// 3. Its password check's verdict on the lane, unread.
    VerdictUnread,
    /// 4. Held by a policy reload under way.
    ReloadHold,
    /// 5. Waiting for its Will lookup, the answer held.
    WillLookup,
    /// 6. Its open waiting in the lifecycle queue, unplanned.
    OpenUnplanned,
    /// 7. Its open planned or stepping.
    OpenPlanned,
    /// 8. Its open taken by the owner, its `Persist` in the owner's box.
    OpenWithOwner,
    /// 9. Its open committed by the writer, the answer unread.
    OpenWithWriter,
    /// 10. Its committed answer (the change and the CONNACK) in the box.
    CommittedInOutbox,
    /// 11. The store's refusal of its open, as the owner's refusal, in the
    ///     box.
    RefusalInOutbox,
    /// 12. A refusal queued on its connection's output, not yet written.
    RefusalQueued,
    /// 13. Its success CONNACK queued on its connection's output.
    SuccessQueued,
    /// 14. Its connection closed before the budget ended, its open sealed.
    Closing,
}

/// What a cell of the table owes.
#[derive(Clone, Copy, Debug)]
enum Owed {
    /// Withdrawn, answered Server busy with this stage, closed `server_busy`.
    Busy(&'static str),
    /// No CONNACK, closed with this code.
    Silent(&'static str),
    /// The answer already queued (this reason) is written, closed with
    /// this code.
    Delivered(u8, &'static str),
    /// The success already queued: an established connection.
    Established,
    /// Not a state a turn can start in, and why.
    Unreachable(&'static str),
}

/// What the store holds of the attempt's ClientID once the run is quiet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stored {
    /// Not read: nothing of the attempt reached the store.
    Unread,
    /// Nothing of the attempt took effect: no session made, a takeover's
    /// incumbent record as it was, no Will published.
    NothingTookEffect,
    /// The reload read by the turn removed the attempt's user: no session
    /// of that user is left, a takeover's incumbent's included, and no
    /// Will was published.
    Revoked,
    /// Its committed open reconciled (record 0071): the session detached,
    /// its expiry running, its Will published once (a loss).
    Reconciled,
}

const CHECK_FIRST: &str = "the password check runs before admission, and what the client sends \
     meanwhile is kept: no takeover can begin before it ends";

/// The table: row, takeover begun, what the cell owes, what the store
/// holds after.
const BUDGET_TABLE: [(Row, bool, Owed, Stored); 28] = [
    (
        Row::CheckQueued,
        false,
        Owed::Busy("check_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::CheckQueued,
        true,
        Owed::Unreachable(CHECK_FIRST),
        Stored::Unread,
    ),
    (
        Row::CheckRunning,
        false,
        Owed::Busy("check_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::CheckRunning,
        true,
        Owed::Unreachable(CHECK_FIRST),
        Stored::Unread,
    ),
    (
        Row::VerdictUnread,
        false,
        Owed::Busy("check_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::VerdictUnread,
        true,
        Owed::Unreachable(CHECK_FIRST),
        Stored::Unread,
    ),
    (
        Row::ReloadHold,
        false,
        Owed::Busy("reload_hold"),
        Stored::NothingTookEffect,
    ),
    (
        Row::ReloadHold,
        true,
        Owed::Silent("connect_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::WillLookup,
        false,
        Owed::Busy("will_lookup"),
        Stored::NothingTookEffect,
    ),
    (
        Row::WillLookup,
        true,
        Owed::Silent("connect_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::OpenUnplanned,
        false,
        Owed::Busy("open_queued"),
        Stored::NothingTookEffect,
    ),
    (
        Row::OpenUnplanned,
        true,
        Owed::Silent("connect_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::OpenPlanned,
        false,
        Owed::Unreachable(
            "the planned set is empty at a turn's start: its members are stepped by the \
             drain that planned them",
        ),
        Stored::Unread,
    ),
    (
        Row::OpenPlanned,
        true,
        Owed::Unreachable(
            "the planned set is empty at a turn's start: its members are stepped by the \
             drain that planned them",
        ),
        Stored::Unread,
    ),
    (
        Row::OpenWithOwner,
        false,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::OpenWithOwner,
        true,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::OpenWithWriter,
        false,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::OpenWithWriter,
        true,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::CommittedInOutbox,
        false,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::CommittedInOutbox,
        true,
        Owed::Silent("connect_deadline"),
        Stored::Reconciled,
    ),
    (
        Row::RefusalInOutbox,
        false,
        Owed::Silent("connect_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::RefusalInOutbox,
        true,
        Owed::Silent("connect_deadline"),
        Stored::NothingTookEffect,
    ),
    (
        Row::RefusalQueued,
        false,
        Owed::Delivered(0x97, "session_refused"),
        Stored::Revoked,
    ),
    (
        Row::RefusalQueued,
        true,
        Owed::Delivered(0x97, "session_refused"),
        Stored::Revoked,
    ),
    (Row::SuccessQueued, false, Owed::Established, Stored::Unread),
    (Row::SuccessQueued, true, Owed::Established, Stored::Unread),
    (
        Row::Closing,
        false,
        Owed::Silent("tls_eof"),
        Stored::Reconciled,
    ),
    (
        Row::Closing,
        true,
        Owed::Silent("tls_eof"),
        Stored::Reconciled,
    ),
];

/// A cell's state, reached: what the test holds and lets go after the
/// turn.
struct Reached {
    clock: crate::mono::Frozen,
    generation: ConnectionGeneration,
    client: TcpStream,
    client_id: Vec<u8>,
    /// The instant the CONNECT's budget has ended at.
    at: Instant,
    /// The incumbent of a takeover, still connected for a check of alice
    /// (rows 4 and 12) or gone.
    incumbent: Option<(ConnectionGeneration, TcpStream)>,
    /// A held control lane, given back after the turn.
    lane: Option<(
        crate::wake::Signalled<crate::writer::ControlRequest>,
        crate::wake::LaneReceiver<crate::writer::ControlRequest>,
    )>,
    /// An answer the test holds, applied after the turn (a late event).
    late: Option<ControlResponse>,
    /// The connection's output, held by the test.
    pause: Option<net::WirePause>,
    /// The end of the connection's transport, held by the test (row 14).
    finish: Option<std::sync::mpsc::SyncSender<()>>,
    /// A TLS connection taken first, its answer held, whose close in the
    /// turn's expiry drains the inputs.
    draining: Option<(
        ConnectionGeneration,
        rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
        ControlResponse,
    )>,
    /// The client of a TLS connection (row 14), read in place of `client`.
    tls: Option<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>,
    /// Another CONNECT waiting for its check, served after the turn (row 3).
    other: Option<(ConnectionGeneration, TcpStream)>,
}

/// The budget's end of the CONNECT of `generation`: the instant its
/// deadline fires (`Peer::connect_at`, one nanosecond past the budget).
fn budget_end(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Instant {
    runtime.peers[&generation]
        .connect_at(runtime.started, runtime.limits.settings.bounds.connect)
        .expect("a CONNECT deadline")
}

/// The writer's lifecycle answers until the one for the open of
/// `generation`, taken from its lane unread; every other answer applied.
fn intercept_open_answer(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    generation: ConnectionGeneration,
) -> ControlResponse {
    let patience = Instant::now() + PATIENCE;
    loop {
        assert!(Instant::now() < patience, "{label}: no answer of the open");
        runtime.connections_at(clock.now()).unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
            let mine = runtime.owner.lifecycle_op_for_connection(generation);
            match response {
                ControlResponse::Lifecycle { operation, .. } if Some(operation) == mine => {
                    return response;
                }
                other => runtime.apply_control_response(other).unwrap(),
            }
        }
        thread::sleep(Duration::from_millis(1));
    }
}

/// The `Persist` of the open of `generation`, taken from the held control
/// lane before the writer reads it, answered as a store at capacity
/// refuses it: the store holds nothing of it.
fn refused_by_the_store(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    generation: ConnectionGeneration,
    held: &crate::wake::LaneReceiver<crate::writer::ControlRequest>,
) -> ControlResponse {
    let patience = Instant::now() + PATIENCE;
    loop {
        let mine = runtime.owner.lifecycle_op_for_connection(generation);
        match held.try_recv() {
            Ok(crate::writer::ControlRequest::Lifecycle(effect, mut permit))
                if mine.is_some_and(|operation| {
                    matches!(effect.effect(), Effect::Persist { command }
                        if command.recipe.operation() == operation)
                }) =>
            {
                permit.advance(crate::writer::permits::Stage::Reply);
                return ControlResponse::Lifecycle {
                    effect: effect.id(),
                    operation: mine.expect("its operation"),
                    reply: StoreReply::Outcome(StoreOutcome::RejectedCertain(
                        RejectReason::SessionCapacityExceeded,
                    )),
                    permit,
                };
            }
            Ok(_) => {}
            Err(_) => {
                assert!(
                    Instant::now() < patience,
                    "{label}: the open's Persist is not in the lane"
                );
                runtime.turn_at(clock.now()).unwrap();
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

/// alice's CONNECT of `client_id`, taken, its check's verdict read.
fn alice_taken(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    generation: ConnectionGeneration,
    client_id: &[u8],
) {
    use super::reconcile_schedules::alice;
    runtime
        .wait_for_credentials(generation, alice(client_id, codec::Version::V5))
        .unwrap();
    served_until(runtime, clock, label, |r| !r.auth.is_waiting(generation));
}

/// An incumbent of `client_id`, connected and served: anonymous, or alice.
fn incumbent_of(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    as_alice: bool,
) -> (ConnectionGeneration, TcpStream) {
    if !as_alice {
        return connected_version(runtime, client_id, codec::Version::V5);
    }
    let (incumbent, mut client) = peer(runtime);
    runtime
        .wait_for_credentials(
            incumbent,
            super::reconcile_schedules::alice(client_id, codec::Version::V5),
        )
        .unwrap();
    super::reconcile_schedules::turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers[&incumbent].connected
    });
    assert_eq!(
        read_frame(&mut client).1.get(1),
        Some(&0),
        "the incumbent's CONNACK"
    );
    (incumbent, client)
}

/// Puts a CONNECT in the state of `row`, a takeover begun for it or not.
#[allow(clippy::too_many_lines)]
fn reach(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    row: Row,
    takeover: bool,
    label: &str,
) -> Reached {
    use super::reconcile_schedules::{ALICE, configure, write_config_of};
    let client_id = format!("table-{row:?}-{takeover}").into_bytes();
    let as_alice = matches!(
        row,
        Row::CheckRunning | Row::VerdictUnread | Row::ReloadHold | Row::RefusalQueued
    );
    if as_alice {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
    }
    let mut incumbent = takeover.then(|| incumbent_of(runtime, &client_id, as_alice));
    // The workers read the real clock. A check that runs up to the end of the
    // budget has the time to end by it, or they would give it up.
    let ahead = Duration::from_secs(if row == Row::CheckRunning { 60 } else { 0 });
    let clock = crate::mono::Frozen::at(Instant::now() + ahead);
    if row == Row::CheckQueued {
        let (generation, client) =
            super::check_pool_schedules::taken_with_workers_held(runtime, directory);
        let at = budget_end(runtime, generation);
        return Reached {
            clock,
            generation,
            client,
            client_id: b"dropped".to_vec(),
            at,
            incumbent,
            lane: None,
            late: None,
            pause: None,
            finish: None,
            draining: None,
            tls: None,
            other: None,
        };
    }
    if row == Row::CheckRunning {
        // dave's check outlasts the row.
        let dave = super::check_pool_schedules::dave_costing(runtime, Duration::from_secs(60));
        super::check_pool_schedules::reinstall(runtime, directory, &[ALICE, &dave]);
    }
    // A reload that narrows alice's reading, and stalls.
    let stalled_reload = |runtime: &mut Runtime<'_>| {
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "{label}: no reload");
    };
    if row == Row::ReloadHold && !takeover {
        stalled_reload(runtime);
    }
    // Rows 10 and 11: a TLS connection taken first, whose close drains.
    let draining = matches!(row, Row::CommittedInOutbox | Row::RefusalInOutbox)
        .then(|| tls_draining_peer(runtime, directory, &clock, label));
    if draining.is_some() {
        clock.advance(Duration::from_millis(1));
    }
    let (generation, client, tls) = if row == Row::Closing {
        let (generation, tls) = tls_accepted_peer(runtime, directory);
        let client = tls.sock.try_clone().unwrap();
        (generation, client, Some(tls))
    } else {
        let (generation, client) = accepted_peer(runtime);
        (generation, client, None)
    };
    let mut reached = Reached {
        clock,
        generation,
        client,
        client_id: client_id.clone(),
        at: Instant::now(),
        incumbent: None,
        lane: None,
        late: None,
        pause: None,
        finish: None,
        draining,
        tls,
        other: None,
    };
    let clock = &reached.clock;
    match row {
        Row::CheckQueued | Row::OpenPlanned => unreachable!("{label}"),
        Row::CheckRunning => {
            let mut connect = super::reconcile_schedules::alice(&client_id, codec::Version::V5);
            connect.credentials.user_name = Some("dave".into());
            let (begun, _) = runtime.auth.check_progress();
            runtime.wait_for_credentials(generation, connect).unwrap();
            // A worker has begun hashing this check.
            let patience = Instant::now() + PATIENCE;
            while runtime.auth.check_progress().0 == begun {
                assert!(
                    Instant::now() < patience,
                    "{label}: no worker began the check"
                );
                thread::sleep(Duration::from_millis(2));
            }
            assert!(runtime.auth.is_waiting(generation), "{label}: not checking");
            // Taken by a worker and still hashing: no hash ends meanwhile.
            let hashed = runtime.auth.pool_counts().0;
            thread::sleep(Duration::from_millis(100));
            assert!(
                runtime.auth.pool_counts().0 == hashed
                    && runtime.auth.check_progress().1 == 0
                    && runtime.auth.is_waiting(generation),
                "{label}: the check is not running"
            );
        }
        Row::VerdictUnread => {
            let (_, sent) = runtime.auth.check_progress();
            runtime
                .wait_for_credentials(
                    generation,
                    super::reconcile_schedules::alice(&client_id, codec::Version::V5),
                )
                .unwrap();
            // The worker has pushed the verdict and raised the signal.
            let patience = Instant::now() + PATIENCE;
            while runtime.auth.check_progress().1 == sent || !runtime.wake.is_pending() {
                assert!(Instant::now() < patience, "{label}: no verdict came back");
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                runtime.auth.is_waiting(generation),
                "{label}: the verdict was read"
            );
            // Another CONNECT waits for its check: the turn reads the lane,
            // the stale verdict included, and serves it later. Accepted a
            // second later, its budget outlasts the turn.
            clock.advance(Duration::from_secs(1));
            let (other, other_client) = accepted_peer(runtime);
            runtime
                .wait_for_credentials(
                    other,
                    super::reconcile_schedules::alice(b"table-other", codec::Version::V5),
                )
                .unwrap();
            reached.other = Some((other, other_client));
        }
        Row::ReloadHold => {
            if takeover {
                // The takeover begins before the reload holds it: the Will
                // lookup's answer, held, is applied once the reload is
                // under way.
                runtime.test_controls.hold_barrier_of = Some(generation);
            }
            alice_taken(runtime, clock, label, generation, &client_id);
            if takeover {
                let old = incumbent.as_ref().expect("an incumbent").0;
                served_until(runtime, clock, label, |r| {
                    !r.peers.contains_key(&old) && r.test_controls.held_barrier.is_some()
                });
                stalled_reload(runtime);
                runtime.test_controls.hold_barrier_of = None;
                let answer = runtime.test_controls.held_barrier.take().expect("held");
                runtime.apply_control_response(answer).unwrap();
            }
            served_until(runtime, clock, label, |r| r.reload_holds(generation));
        }
        Row::WillLookup | Row::OpenUnplanned | Row::OpenWithOwner | Row::RefusalInOutbox => {
            runtime.test_controls.hold_barrier_of = Some(generation);
            let connect = if row == Row::OpenWithOwner {
                will_connect(&client_id, SessionExpiry::After(600))
            } else {
                connect_packet(&client_id)
            };
            runtime.connect(generation, connect).unwrap();
            let old = incumbent.as_ref().map(|(old, _)| *old);
            served_until(runtime, clock, label, |r| {
                r.test_controls.held_barrier.is_some()
                    && old.is_none_or(|old| !r.peers.contains_key(&old))
            });
            match row {
                Row::WillLookup => reached.late = runtime.test_controls.held_barrier.take(),
                Row::OpenUnplanned => {
                    runtime.test_controls.hold_lifecycle_plan = true;
                    let answer = runtime.test_controls.held_barrier.take().expect("held");
                    runtime.apply_control_response(answer).unwrap();
                    served_until(runtime, clock, label, |r| open_queued(r, generation));
                }
                Row::OpenWithOwner => {
                    runtime.test_controls.hold_effects = true;
                    let answer = runtime.test_controls.held_barrier.take().expect("held");
                    runtime.apply_control_response(answer).unwrap();
                    served_until(runtime, clock, label, |r| {
                        !open_queued(r, generation)
                            && r.owner.lifecycle_op_for_connection(generation).is_some()
                    });
                }
                _ => {
                    let lane = hold_control_lane(runtime);
                    let answer = runtime.test_controls.held_barrier.take().expect("held");
                    runtime.apply_control_response(answer).unwrap();
                    let refusal = refused_by_the_store(runtime, clock, label, generation, &lane.1);
                    runtime.writer.threaded_mut().control_sender = lane.0;
                    runtime.test_controls.hold_effects = true;
                    runtime.apply_control_response(refusal).unwrap();
                    runtime.drain_inputs().unwrap();
                    assert!(
                        runtime.owner.outbox().pending().any(|e| matches!(
                            e.effect(),
                            Effect::SessionRefused { connection, .. } if *connection == generation
                        )),
                        "{label}: its refusal is not in the box"
                    );
                }
            }
        }
        Row::OpenWithWriter | Row::CommittedInOutbox | Row::Closing => {
            runtime
                .connect(
                    generation,
                    will_connect(&client_id, SessionExpiry::After(600)),
                )
                .unwrap();
            match row {
                Row::OpenWithWriter => {
                    reached.late = Some(intercept_open_answer(runtime, clock, label, generation));
                }
                Row::CommittedInOutbox => {
                    let answer = intercept_open_answer(runtime, clock, label, generation);
                    runtime.test_controls.hold_effects = true;
                    runtime.apply_control_response(answer).unwrap();
                    runtime.drain_inputs().unwrap();
                    assert!(
                        runtime.peers[&generation].pending
                            && runtime.owner.outbox().pending().any(|e| matches!(
                                e.effect(),
                                Effect::SessionChanged { connection: Some(c), change, .. }
                                    if *c == generation
                                        && matches!(change, mqttiumd_contract::session::SessionChange::Opened { .. })
                            )),
                        "{label}: its committed answer is not in the box"
                    );
                }
                _ => {
                    // Its answer held; then the client ends its stream, the
                    // end of the transport held: the TLS connection retires,
                    // unfinished, across the budget's end. Not held, the
                    // transport could end within the close that cancels it,
                    // and the connection go at once.
                    let answer = intercept_open_answer(runtime, clock, label, generation);
                    reached.at = budget_end(runtime, generation);
                    let pause = runtime.peers[&generation].io.wire_pause();
                    pause.hold_output(true);
                    reached.finish = Some(pause.hold_finish().1);
                    reached.pause = Some(pause);
                    reached
                        .tls
                        .as_mut()
                        .expect("TLS")
                        .sock
                        .shutdown(Shutdown::Write)
                        .unwrap();
                    served_until(runtime, clock, label, |r| {
                        r.peers
                            .get(&generation)
                            .is_some_and(|p| p.retire_code().is_some())
                    });
                    reached.late = Some(answer);
                }
            }
        }
        Row::RefusalQueued => {
            runtime.test_controls.hold_barrier_of = Some(generation);
            alice_taken(runtime, clock, label, generation, &client_id);
            let old = incumbent.as_ref().map(|(old, _)| *old);
            served_until(runtime, clock, label, |r| {
                r.test_controls.held_barrier.is_some()
                    && old.is_none_or(|old| !r.peers.contains_key(&old))
            });
            let lane = hold_control_lane(runtime);
            let answer = runtime.test_controls.held_barrier.take().expect("held");
            runtime.apply_control_response(answer).unwrap();
            let refusal = refused_by_the_store(runtime, clock, label, generation, &lane.1);
            runtime.writer.threaded_mut().control_sender = lane.0;
            // Queued a second before the budget ends, the output held: its
            // closing flush has not reached its fallback at the turn.
            let at = budget_end(runtime, generation);
            clock.advance(at - Duration::from_secs(1) - clock.now());
            let pause = runtime.peers[&generation].io.wire_pause();
            pause.hold_output(true);
            reached.pause = Some(pause);
            runtime.apply_control_response(refusal).unwrap();
            served_until(runtime, clock, label, |r| {
                r.peers[&generation].closing().is_some()
            });
            // A reload that removes alice, read by the turn.
            write_config_of(directory, &[], None);
            runtime.reload.request.raise();
        }
        Row::SuccessQueued => {
            let pause = runtime.peers[&generation].io.wire_pause();
            pause.hold_output(true);
            reached.pause = Some(pause);
            runtime
                .connect(generation, connect_packet(&client_id))
                .unwrap();
            served_until(runtime, clock, label, |r| {
                r.peers[&generation].connected && !r.peers[&generation].pending
            });
        }
    }
    if row != Row::Closing {
        reached.at = budget_end(runtime, generation);
    }
    if let Some((old, client)) = incumbent.take() {
        reached.incumbent = Some((old, client));
    }
    assert!(
        clock.now() < reached.at,
        "{label}: the state was reached past the budget"
    );
    reached
}

/// One cell: the state reached, one turn past the budget, what that turn
/// decided, the later events, and what the client and the store end with.
#[allow(clippy::too_many_lines)]
fn budget_cell(row: Row, takeover: bool, owed: Owed, stored: Stored) {
    with_runtime(128, |runtime, directory| {
        let label = format!("row {row:?}, takeover {takeover}");
        let mut reached = reach(runtime, directory, row, takeover, &label);
        let generation = reached.generation;
        let clock = &reached.clock;
        assert_eq!(
            runtime.takeover_begun(generation),
            takeover,
            "{label}: the takeover flag"
        );
        if row == Row::Closing {
            assert!(
                runtime
                    .peers
                    .get(&generation)
                    .is_some_and(|p| p.retire_code().is_some()),
                "{label}: not retiring before the turn"
            );
        }
        // Rows 10 and 11: dispatch is let go before the turn, and every
        // frame offered to the connection is counted.
        let offers = matches!(row, Row::CommittedInOutbox | Row::RefusalInOutbox).then(|| {
            runtime.test_controls.hold_effects = false;
            offers_of(runtime, generation)
        });
        // And the TLS connection taken first ends its stream: its end, read
        // in the turn after the expiry, closes it and drains the inputs.
        if let Some((_, tls_client, _)) = reached.draining.as_mut() {
            tls_client.sock.shutdown(Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(100));
        }
        // Row 6: planning is let go before the turn.
        if row == Row::OpenUnplanned {
            runtime.test_controls.hold_lifecycle_plan = false;
        }
        // Row 13: a stale CONNECT entry, due at the turn, for a connection
        // whose success is queued.
        if row == Row::SuccessQueued {
            let peer = runtime.peers.get_mut(&generation).unwrap();
            runtime
                .peer_deadlines
                .forget(generation, peer, runtime.started);
            peer.armed = 0;
            runtime.peer_deadlines.push(
                reached.at,
                generation,
                PeerDeadline::Connect,
                peer,
                runtime.started,
            );
        }
        // The store before the turn: what a takeover's incumbent left.
        let client_id = reached.client_id.clone();
        let before = held_of(directory, &client_id);
        // One turn past the budget.
        clock.advance(reached.at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        if let Some(offers) = &offers {
            assert_eq!(offers.try_iter().count(), 0, "{label}: a frame was offered");
        }
        if row == Row::Closing {
            assert!(
                runtime
                    .peers
                    .get(&generation)
                    .is_none_or(|p| p.retire_code().is_some())
                    && !runtime.will_connects.contains_key(&generation)
                    && !open_queued(runtime, generation),
                "{label}: the retiring connection after the turn: {:?}",
                runtime
                    .peers
                    .get(&generation)
                    .map(|p| (p.retire_code(), p.closing())),
            );
        }
        if row == Row::SuccessQueued {
            assert!(
                !runtime
                    .peer_deadlines
                    .entries(runtime.started)
                    .any(|(_, g, kind)| g == generation && kind == PeerDeadline::Connect),
                "{label}: the stale entry was kept"
            );
        }
        // What the turn decided.
        let state = format!(
            "{:?}",
            runtime.peers.get(&generation).map(|p| (
                p.connected,
                p.pending,
                p.closing().map(|c| c.0),
                p.retire_code()
            ))
        );
        match owed {
            Owed::Busy(_) | Owed::Silent(_) => {
                assert!(ended(runtime, generation), "{label}: not ended: {state}");
                assert!(
                    !runtime.will_connects.contains_key(&generation)
                        && !open_queued(runtime, generation)
                        && !runtime.auth.is_waiting(generation)
                        && !runtime.reload_holds(generation),
                    "{label}: a copy of the attempt was left"
                );
                if let Owed::Busy(_) = owed {
                    assert!(
                        !runtime
                            .session_requests
                            .values()
                            .any(|p| p.connection == generation),
                        "{label}: its session request was left"
                    );
                }
            }
            Owed::Delivered(_, code) => {
                assert_eq!(
                    runtime
                        .peers
                        .get(&generation)
                        .and_then(|p| p.closing().map(|c| c.0)),
                    Some(code),
                    "{label}: the queued answer was not kept: {state}"
                );
            }
            Owed::Established => {
                assert!(
                    runtime
                        .peers
                        .get(&generation)
                        .is_some_and(|p| p.connected && !p.pending && p.closing().is_none()),
                    "{label}: not established: {state}"
                );
            }
            Owed::Unreachable(_) => unreachable!(),
        }
        // The later events: what was held is let go.
        runtime.test_controls.hold_lifecycle_plan = false;
        runtime.test_controls.hold_effects = false;
        runtime.test_controls.hold_barrier_of = None;
        runtime.reload.test_deferrals = 0;
        runtime.auth.allow_checks(None);
        if let Some((writers, _)) = reached.lane.take() {
            runtime.writer.threaded_mut().control_sender = writers;
        }
        if let Some(late) = reached.late.take() {
            runtime.apply_control_response(late).unwrap();
        }
        drop(reached.finish.take());
        if let Some(pause) = reached.pause.take() {
            pause.hold_output(false);
        }
        if let Some((draining, mut tls_client, late)) = reached.draining.take() {
            served_until(runtime, clock, &label, |r| {
                r.peers
                    .get(&draining)
                    .is_none_or(|p| p.closing().is_some() || p.retire_code().is_some())
            });
            if let Some(offers) = &offers {
                assert_eq!(
                    offers.try_iter().count(),
                    0,
                    "{label}: offered in the drain"
                );
            }
            runtime.apply_control_response(late).unwrap();
            served_until(runtime, clock, &label, |r| !r.peers.contains_key(&draining));
            assert!(
                tls_read_to_end(&mut tls_client).is_empty(),
                "{label}: the TLS peer read"
            );
        }
        if let Some((other, mut other_client)) = reached.other.take() {
            served_until(runtime, clock, &label, |r| {
                r.peers
                    .get(&other)
                    .is_none_or(|p| p.connected && !p.pending)
            });
            let (first, body) = read_frame(&mut other_client);
            assert_eq!(
                (first, body.get(1)),
                (0x20, Some(&0)),
                "{label}: the other CONNECT"
            );
            assert!(
                runtime.peers.contains_key(&other),
                "{label}: the other CONNECT"
            );
        }
        if let Owed::Established = owed {
            let (first, body) = served_frame(runtime, &mut reached.client);
            assert_eq!(
                (first, body.get(1)),
                (0x20, Some(&0)),
                "{label}: its CONNACK"
            );
            runtime.packet(generation, 0xc0, Vec::new()).unwrap();
            let (first, _) = served_frame(runtime, &mut reached.client);
            assert_eq!(first, 0xd0, "{label}: not served after its CONNACK");
            return;
        }
        served_through_reload(runtime, clock, &label, |r| {
            !r.peers.contains_key(&generation)
                && r.reload.event.is_none()
                && r.reload.pending.is_none()
                && quiet(r)
                // A reconciled open's Will is admitted after its detachment.
                && (stored != Stored::Reconciled || held_of(directory, &client_id).3 > 0)
        });
        // Nothing for it went on: no open queued or made since.
        assert!(
            !open_queued(runtime, generation)
                && runtime
                    .owner
                    .lifecycle_op_for_connection(generation)
                    .is_none(),
            "{label}: a later event advanced it"
        );
        let read = match reached.tls.as_mut() {
            Some(tls) => tls_read_to_end(tls),
            None => read_to_end(&mut reached.client, &label),
        };
        let expected = match owed {
            Owed::Busy(_) => busy_connack(codec::Version::V5, 0x89),
            Owed::Delivered(reason, _) => busy_connack(codec::Version::V5, reason),
            _ => Vec::new(),
        };
        assert_eq!(read, expected, "{label}: what the client read");
        let key = generation.get().to_string();
        let mine = |kind: &str| {
            journal_of(directory, kind)
                .into_iter()
                .filter(|r| r["connection"].as_str() == Some(key.as_str()))
                .collect::<Vec<_>>()
        };
        let busy = mine("connect_busy");
        let closed = mine("connection_closed");
        assert_eq!(closed.len(), 1, "{label}: {closed:?}");
        match owed {
            Owed::Busy(stage) => {
                assert_eq!(busy.len(), 1, "{label}: {busy:?}");
                assert_eq!(busy[0]["details"]["stage"], stage, "{label}");
                assert_eq!(closed[0]["details"]["code"], "server_busy", "{label}");
            }
            Owed::Silent(code) | Owed::Delivered(_, code) => {
                assert!(busy.is_empty(), "{label}: {busy:?}");
                assert_eq!(closed[0]["details"]["code"], code, "{label}");
            }
            _ => unreachable!(),
        }
        let (sessions, _, _, published) = held_of(directory, &reached.client_id);
        match stored {
            Stored::Unread => {}
            Stored::NothingTookEffect => {
                // A takeover's incumbent left its record; the attempt
                // wrote nothing over it.
                assert!(
                    sessions == before.0 && published == 0,
                    "{label}: the store: {sessions:?} (before {:?}), {published} published",
                    before.0
                );
                if !takeover {
                    assert!(
                        sessions.is_empty(),
                        "{label}: a session was made: {sessions:?}"
                    );
                }
            }
            Stored::Revoked => {
                assert!(
                    sessions.is_empty() && published == 0,
                    "{label}: the store: {sessions:?}, {published} published"
                );
            }
            Stored::Reconciled => {
                assert!(
                    sessions.len() == 1
                        && sessions[0].detached.is_some()
                        && sessions[0].expiry == SessionExpiry::After(600)
                        && published == 1,
                    "{label}: not reconciled: {sessions:?}, {published} published"
                );
            }
        }
    });
}

/// Every cell of the table of the CONNECT budget, in one run each: every
/// state a taken CONNECT can hold at the start of the turn its budget ends
/// in, a takeover begun for it or not. A cell no turn can start in says
/// why in the table, and is tried for in
/// `every_cell_called_unreachable_refuses_the_attempt_to_reach_it`.
#[test]
fn every_state_of_a_taken_connect_ends_as_the_budget_table_says() {
    for (row, takeover, owed, stored) in BUDGET_TABLE {
        if !matches!(owed, Owed::Unreachable(_)) {
            budget_cell(row, takeover, owed, stored);
        }
    }
}

// ---- The cells the table calls unreachable -----------------------------

/// A connection of `client_id` served as `user`, without a password check.
fn served_as(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    user: crate::security::PeerAuth,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let peer = runtime.peers.get_mut(&generation).unwrap();
    peer.version = Some(codec::Version::V5);
    peer.auth = user;
    runtime
        .connect_admitted(generation, connect_packet(client_id))
        .unwrap();
    turns_until(runtime, Instant::now, |r| {
        r.session_requests.is_empty() && r.peers[&generation].connected
    });
    assert_eq!(read_frame(&mut client).1.get(1), Some(&0), "its CONNACK");
    (generation, client)
}

/// A user's CONNECT waits for its password check, an earlier connection of
/// its session served beside it. Nothing begins the takeover before the
/// check ends:
///
/// - the pump of the CONNECTs admitted does not know it: its waiter and its
///   session request are made after the check (`connect_admitted`);
/// - a second CONNECT on the same connection, one that needs no check and
///   would take the session of another connection over as soon as it was
///   read, is kept behind the first (`Peer::input_held`).
///
/// The check then ends, and the takeover begins with nothing waiting for a
/// check any more; one that cannot end in time is answered busy, both
/// earlier connections untouched.
fn a_takeover_is_tried_during_a_password_check(row: Row, why: &str) {
    use super::check_pool_schedules::dave_costing;
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = format!("{row:?}, a takeover tried ({why})");
        let (own, other) = (b"tried-own".as_slice(), b"tried-other".as_slice());
        let user = if row == Row::CheckRunning {
            "dave"
        } else {
            "alice"
        };
        // Passwords are checked, and a client without one is served.
        let install = |runtime: &mut Runtime<'_>, lines: &[&str]| {
            let conf = write_config_of(directory, lines, None);
            let text = std::fs::read_to_string(&conf).unwrap();
            let text = text.replace("allow_anonymous false", "allow_anonymous true");
            std::fs::write(&conf, text).unwrap();
            configure(runtime, &conf);
        };
        install(runtime, &[ALICE]);
        if row == Row::CheckRunning {
            // dave's check outlasts the row.
            let dave = dave_costing(runtime, Duration::from_secs(60));
            install(runtime, &[ALICE, &dave]);
        }
        let principal = SharedBytes::copy_from(user.as_bytes(), 64).unwrap();
        let (incumbent, _incumbent_client) =
            served_as(runtime, own, crate::security::PeerAuth::User(principal));
        let (bystander, _bystander_client) =
            served_as(runtime, other, crate::security::PeerAuth::Anonymous);
        // The workers read the real clock (`reach`).
        let ahead = Duration::from_secs(if row == Row::CheckRunning { 60 } else { 0 });
        let clock = crate::mono::Frozen::at(Instant::now() + ahead);
        let (generation, mut client) = accepted_peer(runtime);
        if row == Row::CheckQueued {
            runtime.auth.allow_checks(Some(0));
        }
        let mut connect = alice(own, codec::Version::V5);
        connect.credentials.user_name = Some(user.into());
        runtime.wait_for_credentials(generation, connect).unwrap();
        let patience = Instant::now() + PATIENCE;
        loop {
            let (begun, sent) = runtime.auth.check_progress();
            if match row {
                Row::CheckQueued => runtime.auth.queued_checks() == 1,
                Row::CheckRunning => begun == 1 && sent == 0,
                _ => sent == 1,
            } {
                break;
            }
            assert!(Instant::now() < patience, "{label}: not reached");
            thread::sleep(Duration::from_millis(1));
        }
        // The second CONNECT: MQTT 5, no user name.
        let mut second = vec![0x10, 13 + u8::try_from(other.len()).unwrap()];
        second.extend_from_slice(&[0, 4, b'M', b'Q', b'T', b'T', 5, 0, 0, 0, 0, 0]);
        second.push(u8::try_from(other.len()).unwrap());
        second.extend_from_slice(other);
        client.write_all(&second).unwrap();
        // The pump of the CONNECTs admitted, then the visits, until the
        // second CONNECT has been read; the verdicts are left on the lane.
        let kept = |r: &Runtime<'_>| {
            r.peers[&generation]
                .cold
                .as_deref()
                .is_some_and(|cold| cold.held_packet.is_some())
        };
        let mut visits_after = 0;
        while visits_after < 3 {
            assert!(
                Instant::now() < patience,
                "{label}: the second CONNECT was not kept"
            );
            runtime.pump_will_connects().unwrap();
            runtime.connections_at(clock.now()).unwrap();
            assert!(
                !runtime.takeover_begun(generation),
                "{label}: a takeover began during the check"
            );
            assert!(
                runtime.auth.is_waiting(generation)
                    && !runtime.will_connects.contains_key(&generation)
                    && runtime.session_requests.of(generation).is_none()
                    && !ended(runtime, generation),
                "{label}: the CONNECT went on without its check"
            );
            visits_after += usize::from(kept(runtime));
            thread::sleep(Duration::from_millis(1));
        }
        for old in [incumbent, bystander] {
            assert!(
                runtime.peers[&old].connected && !ended(runtime, old),
                "{label}: an earlier connection was touched"
            );
        }
        if row == Row::CheckRunning {
            let at = budget_end(runtime, generation);
            clock.advance(at - clock.now());
            runtime.turn_at(clock.now()).unwrap();
            // Or it has gone, its answer written within the turn.
            let peer = runtime.peers.get(&generation);
            let code = peer.map(|p| p.closing().map(|c| c.0));
            assert!(
                matches!(code, None | Some(Some("server_busy"))),
                "{label}: not answered busy: {code:?}"
            );
            served_until(runtime, &clock, &label, |r| {
                !r.peers.contains_key(&generation)
            });
            assert_eq!(
                read_to_end(&mut client, &label),
                busy_connack(codec::Version::V5, 0x89),
                "{label}: what the client read"
            );
            for old in [incumbent, bystander] {
                assert!(
                    runtime.peers[&old].connected && !ended(runtime, old),
                    "{label}: an earlier connection was touched at the deadline"
                );
            }
            return;
        }
        // The takeover was there to begin: it does once the check ended.
        runtime.auth.allow_checks(None);
        served_until(runtime, &clock, &label, |r| {
            let begun = r.takeover_begun(generation);
            assert!(
                !(begun && r.auth.is_waiting(generation)),
                "{label}: a takeover began during the check"
            );
            begun
        });
    });
}

/// The other way round: a CONNECT for which a takeover began, held by a
/// reload that also replaces the password tables, goes on to its session
/// when the reload ends. It never waits for a password check again: a check
/// is queued only as a first CONNECT is read (`admit_connect`).
#[test]
fn a_connect_with_a_takeover_begun_never_waits_for_a_check_again() {
    use super::reconcile_schedules::ALICE;
    with_runtime(128, |runtime, directory| {
        let label = "a takeover, then new password tables";
        let mut reached = reach(runtime, directory, Row::ReloadHold, true, label);
        let generation = reached.generation;
        assert!(runtime.takeover_begun(generation) && runtime.reload_holds(generation));
        super::check_pool_schedules::reinstall(runtime, directory, &[ALICE]);
        runtime.reload.test_deferrals = 0;
        served_through_reload(runtime, &reached.clock, label, |r| {
            assert!(
                !r.auth.is_waiting(generation),
                "{label}: checked again with its takeover begun"
            );
            r.peers[&generation].connected
        });
        let (first, body) = served_frame(runtime, &mut reached.client);
        assert_eq!((first, body.get(1)), (0x20, Some(&0)), "{label}");
    });
}

/// What tries to leave members of a planned set waiting at a turn's end.
#[derive(Clone, Copy, Debug)]
enum SetCut {
    /// The drain that planned the set has one step to take.
    StepBudget,
    /// The core refuses the second member.
    Refused,
}

/// A CONNECT's open is the last of a set of five planned together, and the
/// drain that planned them is cut short after the first. No member is left
/// planned: the drain steps a set whole beyond its budget (`step_inputs`),
/// and a refused member goes back to the queue with those behind it
/// (`Lifecycle::member_refused`). The next turn, past the CONNECT's budget,
/// finds its open with the core, or unplanned.
fn a_planned_set_is_cut_short(takeover: bool, cut: SetCut, why: &str) {
    fn second_member(input: &Input) -> bool {
        matches!(
            input,
            Input::OpenSessionAt { client_id, .. } | Input::OpenSessionWillAt { client_id, .. }
                if client_id.as_slice() == b"set-1"
        )
    }
    const BESIDE: usize = 4;
    with_runtime(128, |runtime, _| {
        let label = format!("OpenPlanned, takeover {takeover}, {cut:?} ({why})");
        let client_id = b"set-last".as_slice();
        let incumbent = takeover.then(|| incumbent_of(runtime, client_id, false));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.test_controls.hold_lifecycle_plan = true;
        let mut beside = Vec::new();
        for n in 0..BESIDE {
            let (other, other_client) = peer(runtime);
            runtime
                .connect(other, connect_packet(format!("set-{n}").as_bytes()))
                .unwrap();
            served_until(runtime, &clock, &label, |r| open_queued(r, other));
            beside.push((other, other_client));
        }
        let (generation, mut client) = accepted_peer(runtime);
        runtime
            .connect(generation, connect_packet(client_id))
            .unwrap();
        served_until(runtime, &clock, &label, |r| open_queued(r, generation));
        assert_eq!(runtime.takeover_begun(generation), takeover, "{label}");
        assert!(
            incumbent.is_none_or(|(old, _)| !runtime.peers.contains_key(&old)),
            "{label}: the incumbent is still there"
        );
        match cut {
            // What the core takes stays there.
            SetCut::StepBudget => {
                runtime.limits.drain_steps = 1;
                runtime.test_controls.hold_effects = true;
            }
            SetCut::Refused => runtime.test_controls.force_result_slots = Some(second_member),
        }
        runtime.test_controls.lifecycle_plans.clear();
        runtime.test_controls.hold_lifecycle_plan = false;
        runtime.drain_inputs().unwrap();
        // The set was planned whole, and stepped member by member.
        assert!(
            matches!(
                runtime.test_controls.lifecycle_plans.first(),
                Some(lifecycle_queue::waiting::Decision::Admit(set)) if set.len() == BESIDE + 1
            ),
            "{label}: {:?}",
            runtime.test_controls.lifecycle_plans
        );
        assert_eq!(
            runtime.lifecycle.planned_len(),
            0,
            "{label}: a member is left planned at the end of the drain"
        );
        let with_core = runtime
            .owner
            .lifecycle_op_for_connection(generation)
            .is_some();
        let queued = open_queued(runtime, generation);
        let busy = match cut {
            SetCut::StepBudget => {
                assert!(with_core && !queued, "{label}: not with the core");
                false
            }
            SetCut::Refused => {
                assert!(!with_core && queued, "{label}: not back in the queue");
                !takeover
            }
        };
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended");
        // Every hold let go: the connection ends as its cell says.
        runtime.limits.drain_steps = Limits::BOUNDED.drain_steps;
        runtime.test_controls.hold_effects = false;
        runtime.test_controls.force_result_slots = None;
        served_until(runtime, &clock, &label, |r| {
            assert_eq!(r.lifecycle.planned_len(), 0, "{label}: at a turn's start");
            !r.peers.contains_key(&generation)
        });
        let read = read_to_end(&mut client, &label);
        let owed = if busy {
            busy_connack(codec::Version::V5, 0x89)
        } else {
            Vec::new()
        };
        assert_eq!(read, owed, "{label}: what the client read");
    });
}

/// Every cell the table calls unreachable: the state is tried for, and what
/// refuses it is met.
#[test]
fn every_cell_called_unreachable_refuses_the_attempt_to_reach_it() {
    for (row, takeover, owed, _) in BUDGET_TABLE {
        let Owed::Unreachable(why) = owed else {
            continue;
        };
        match (row, takeover) {
            (Row::CheckQueued | Row::CheckRunning | Row::VerdictUnread, true) => {
                a_takeover_is_tried_during_a_password_check(row, why);
            }
            (Row::OpenPlanned, _) => {
                a_planned_set_is_cut_short(takeover, SetCut::StepBudget, why);
                a_planned_set_is_cut_short(takeover, SetCut::Refused, why);
            }
            _ => panic!("row {row:?}, takeover {takeover}: no attempt to reach it"),
        }
    }
}

// ---- The replays of the model's counterexamples ------------------------

/// Everything a TLS client reads until its stream ends.
fn tls_read_to_end(
    client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) -> Vec<u8> {
    client.sock.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut read = Vec::new();
    let mut buffer = [0u8; 64];
    loop {
        match client.read(&mut buffer) {
            Ok(0) | Err(_) => return read,
            Ok(n) => read.extend_from_slice(&buffer[..n]),
        }
    }
}

/// The close codes journalled for `generation`.
pub(super) fn closed_codes(
    directory: &Path,
    generation: ConnectionGeneration,
) -> Vec<serde_json::Value> {
    let key = generation.get().to_string();
    journal_of(directory, "connection_closed")
        .into_iter()
        .filter(|r| r["connection"].as_str() == Some(key.as_str()))
        .map(|r| r["details"]["code"].clone())
        .collect()
}

/// A TLS connection taken first, its open committed and its answer held
/// by the test: past its budget in the same turn as a later CONNECT, it
/// is decided first, and its close, TLS, drains the inputs inside the
/// turn's expiry.
/// A TLS connection accepted at the instant the product stamps an
/// acceptance, as `accepted_peer`: its CONNECT deadline is the product's.
fn tls_accepted_peer(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) {
    let (generation, client) = tls_test_peer(runtime, directory);
    let shift = u64::try_from(PATIENCE.saturating_sub(CONNECT_DEADLINE).as_nanos()).unwrap();
    let peer = runtime.peers.get_mut(&generation).unwrap();
    peer.created_ns = peer.created_ns.saturating_sub(shift);
    // Its CONNECT entry, armed at the earlier stamp, is armed again.
    let (started, progress) = (runtime.started, runtime.progress_at);
    let peer = runtime.peers.get_mut(&generation).unwrap();
    runtime.peer_deadlines.forget(generation, peer, started);
    peer.armed = 0;
    runtime
        .peer_deadlines
        .arm(generation, peer, started, progress);
    (generation, client)
}

fn tls_draining_peer(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    clock: &crate::mono::Frozen,
    label: &str,
) -> (
    ConnectionGeneration,
    rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    ControlResponse,
) {
    let (generation, client) = tls_test_peer(runtime, directory);
    runtime
        .connect(generation, connect_packet(b"draining-tls"))
        .unwrap();
    let answer = intercept_open_answer(runtime, clock, label, generation);
    (generation, client, answer)
}

/// Model `MConnectBudget`, configuration `released-chained-reload`: a
/// CONNECT held by a stalled reload is answered busy at its budget while
/// its output is held, and a second reload, read when the first ends,
/// removes its user. The busy answer already queued is the connection's
/// last frame: the second reload neither refuses nor closes it, and the
/// client reads Server busy once its output is let go.
#[test]
fn chained_reload_keeps_queued_busy_while_output_held() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "chained";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "{label}: no reload");
        let (held, mut client) = accepted_peer(runtime);
        runtime
            .wait_for_credentials(held, alice(b"chained-held", codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| r.reload_holds(held));
        // The second reload: alice removed.
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(
            runtime.reload.pending.is_some(),
            "{label}: the second reload is not pending"
        );
        let pause = runtime.peers[&held].io.wire_pause();
        pause.hold_output(true);
        let at = budget_end(runtime, held);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert_eq!(
            runtime
                .peers
                .get(&held)
                .and_then(|p| p.closing().map(|c| c.0)),
            Some("server_busy"),
            "{label}: not answered busy at its budget"
        );
        // The first reload ends, the second begins and ends: the busy
        // answer stays queued, the output held, within its flush's
        // fallback.
        runtime.reload.test_deferrals = 0;
        let patience = Instant::now() + PATIENCE;
        while runtime.reload.event.is_some() || runtime.reload.pending.is_some() {
            assert!(
                Instant::now() < patience,
                "{label}: {:?}",
                runtime.reload_pages()
            );
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
            if clock.now() < at + CLOSE_FLUSH_FALLBACK / 2 {
                clock.advance(Duration::from_millis(10));
            }
        }
        assert!(
            runtime
                .peers
                .get(&held)
                .is_some_and(|p| p.retire_code().is_none()
                    && p.closing().map(|c| c.0) == Some("server_busy")),
            "{label}: the reload ended its busy answer: {:?}",
            closed_codes(directory, held)
        );
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&held));
        assert_eq!(
            read_to_end(&mut client, label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the held CONNECT's answer"
        );
        assert_eq!(
            closed_codes(directory, held),
            vec!["server_busy"],
            "{label}"
        );
    });
}

/// Where a refusal read past the budget is stepped in the turn.
#[derive(Clone, Copy, Debug)]
enum RefusalOrder {
    /// The turn's own order, after its expiry.
    Turn,
    /// A drain nested in the turn's expiry, a TLS connection's close
    /// decided first, steps it while the CONNECT's close is latched.
    NestedDrain,
}

fn capacity_refusal_past_deadline(order: RefusalOrder) {
    with_runtime(128, |runtime, directory| {
        let label = format!("{order:?}");
        let clock = crate::mono::Frozen::at(Instant::now());
        let draining = matches!(order, RefusalOrder::NestedDrain)
            .then(|| tls_draining_peer(runtime, directory, &clock, &label));
        clock.advance(Duration::from_millis(1));
        let (refused, mut client) = peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(refused);
        runtime
            .connect(refused, connect_packet(b"capacity-late"))
            .unwrap();
        served_until(runtime, &clock, &label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        let lane = hold_control_lane(runtime);
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        let refusal = refused_by_the_store(runtime, &clock, &label, refused, &lane.1);
        runtime.writer.threaded_mut().control_sender = lane.0;
        // The store's refusal is in hand when the turn begins.
        runtime.apply_control_response(refusal).unwrap();
        let at = budget_end(runtime, refused);
        if let Some((tls, ..)) = &draining {
            assert!(
                budget_end(runtime, *tls) < at,
                "{label}: the TLS peer is not first"
            );
        }
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, refused), "{label}: not ended by the turn");
        let (late, mut tls_client) = match draining {
            Some((_, tls_client, late)) => (Some(late), Some(tls_client)),
            None => (None, None),
        };
        if let Some(late) = late {
            runtime.apply_control_response(late).unwrap();
        }
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&refused) && quiet(r)
        });
        assert_eq!(
            read_to_end(&mut client, &label),
            Vec::<u8>::new(),
            "{label}: read"
        );
        assert_eq!(
            closed_codes(directory, refused),
            vec!["connect_deadline"],
            "{label}"
        );
        let key = refused.get().to_string();
        let refusals: Vec<_> = journal_of(directory, "session_refused")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert!(
            refusals.iter().all(|r| r["details"]["answered"] == false),
            "{label}: the refusal was answered: {refusals:?}"
        );
        if let Some(tls_client) = tls_client.as_mut() {
            assert!(
                tls_read_to_end(tls_client).is_empty(),
                "{label}: the TLS peer read"
            );
        }
    });
}

/// The refused connection is TLS, alone: its own close, decided in the
/// turn's expiry, drains the inputs while the store's refusal is in hand.
fn capacity_refusal_past_deadline_own_tls_close() {
    with_runtime(128, |runtime, directory| {
        let label = "own TLS close";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (refused, mut client) = tls_test_peer(runtime, directory);
        runtime.test_controls.hold_barrier_of = Some(refused);
        runtime
            .connect(refused, connect_packet(b"capacity-own-tls"))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        let lane = hold_control_lane(runtime);
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        let refusal = refused_by_the_store(runtime, &clock, label, refused, &lane.1);
        runtime.writer.threaded_mut().control_sender = lane.0;
        runtime.apply_control_response(refusal).unwrap();
        let at = budget_end(runtime, refused);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, refused), "{label}: not ended by the turn");
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&refused) && quiet(r)
        });
        assert!(tls_read_to_end(&mut client).is_empty(), "{label}: read");
        assert_eq!(
            closed_codes(directory, refused),
            vec!["connect_deadline"],
            "{label}"
        );
    });
}

/// Model `MConnectBudget`, configuration `released-refusal-order`: the
/// store's certain refusal of an open, read in the turn past the CONNECT's
/// budget, closes the connection silently whether the turn's order, the
/// drain of its own TLS close or a drain nested in another connection's
/// close steps it: no 0x97.
#[test]
fn capacity_refusal_past_deadline_closes_silently_in_both_orders() {
    capacity_refusal_past_deadline(RefusalOrder::Turn);
    capacity_refusal_past_deadline_own_tls_close();
    capacity_refusal_past_deadline(RefusalOrder::NestedDrain);
}

/// Model `MConnectBudget`, configurations `released-reentry-opened` and
/// `mut-early-drop-req`: a TLS CONNECT with a persistent session (600 s)
/// and a Will, its open committed and the change with its CONNACK held in
/// the owner's box (a blocked outbox), reaches its budget. It is closed
/// without CONNACK, and nothing is closed inside the application of the
/// change: once the box is let go, the committed open is reconciled, the
/// session detached with its expiry running and the Will published once.
/// A reconnect of the ClientID resumes the session (Session Present 1) and
/// publishes no second Will.
#[test]
fn committed_open_past_deadline_reconciles_persistent_will_without_reentry() {
    with_runtime(128, |runtime, directory| {
        let label = "persistent with a Will";
        let client_id = b"reentry-will";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        let answer = intercept_open_answer(runtime, &clock, label, generation);
        runtime.test_controls.hold_effects = true;
        runtime.apply_control_response(answer).unwrap();
        runtime.drain_inputs().unwrap();
        assert!(
            !runtime.owner.outbox_is_empty() && runtime.peers[&generation].pending,
            "{label}: the committed answer is not in the box"
        );
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended by the turn");
        runtime.test_controls.hold_effects = false;
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation) && quiet(r) && held_of(directory, client_id).3 > 0
        });
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
        assert_eq!(
            closed_codes(directory, generation),
            vec!["connect_deadline"],
            "{label}"
        );
        let (sessions, _, _, published) = held_of(directory, client_id);
        assert!(
            sessions.len() == 1
                && sessions[0].detached.is_some()
                && sessions[0].expiry == SessionExpiry::After(600)
                && published == 1,
            "{label}: not reconciled: {sessions:?}, {published} published"
        );
        let (again, mut again_client) = peer(runtime);
        runtime
            .connect(again, connect_packet_expiring_at(client_id, 600))
            .unwrap();
        let (first, body) = served_frame(runtime, &mut again_client);
        assert_eq!(
            (first, body.first(), body.get(1)),
            (0x20, Some(&1), Some(&0)),
            "{label}: the reconnect's CONNACK"
        );
        let (_, _, _, published) = held_of(directory, client_id);
        assert_eq!(published, 1, "{label}: the Will was published again");
    });
}

// ---- One witness per correction of the design's check -------------------

/// Correction 1: a CONNECT whose takeover began waits for its Will
/// barrier's answer when its budget ends; its connection, TLS with its
/// output held, is still retiring when the answer comes. The answer is
/// ignored: no open is queued or held for it, no barrier sent again, and
/// it ends without CONNACK.
#[test]
fn a_takeover_waiting_for_its_will_barrier_ignores_the_late_answer() {
    with_runtime(128, |runtime, directory| {
        let label = "late barrier";
        let client_id = b"late-barrier";
        let (incumbent, _incumbent_client) =
            connected_version(runtime, client_id, codec::Version::V5);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut client) = tls_test_peer(runtime, directory);
        runtime.test_controls.hold_barrier_of = Some(successor);
        runtime
            .connect(successor, connect_packet(client_id))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        assert!(runtime.takeover_begun(successor), "{label}: no takeover");
        let pause = runtime.peers[&successor].io.wire_pause();
        pause.hold_output(true);
        // The TLS transport, cancelled by the close, ends at once: held
        // before it reads finished, the connection stays retiring for
        // every turn until the release, whatever the threads' order.
        let (at_hold, release) = pause.hold_finish();
        let at = budget_end(runtime, successor);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        at_hold.recv_timeout(PATIENCE).expect("the transport ended");
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime
                .peers
                .get(&successor)
                .is_some_and(|p| p.retire_code().is_some()),
            "{label}: the TLS connection is not retiring"
        );
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        runtime.pump_will_connects().unwrap();
        assert!(
            !runtime.will_connects.contains_key(&successor)
                && !runtime
                    .lifecycle
                    .all()
                    .any(|w| w.connection == Some(successor))
                && !runtime.reload_holds(successor)
                && runtime
                    .owner
                    .lifecycle_op_for_connection(successor)
                    .is_none(),
            "{label}: the late answer advanced the attempt"
        );
        drop(release);
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&successor) && quiet(r)
        });
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
        assert_eq!(
            closed_codes(directory, successor),
            vec!["connect_deadline"],
            "{label}"
        );
    });
}

/// Correction 2: a success CONNACK queued before the budget ends makes an
/// established connection; a reload that removes its user still closes
/// it at once, as any established connection of a revoked principal.
#[test]
fn a_success_queued_before_its_budget_is_still_revoked_by_a_reload() {
    use super::reconcile_schedules::{ALICE, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "revoked";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = accepted_peer(runtime);
        let pause = runtime.peers[&generation].io.wire_pause();
        pause.hold_output(true);
        alice_taken(runtime, &clock, label, generation, b"revoked");
        served_until(runtime, &clock, label, |r| {
            r.peers[&generation].connected && !r.peers[&generation].pending
        });
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation)
        });
        assert_eq!(
            closed_codes(directory, generation),
            vec!["policy_reload"],
            "{label}"
        );
    });
}

/// Every frame offered to the output of `generation` from now on, kept by
/// the test in place of its transport's lane: an offer is counted whether
/// or not a close cancels it later.
fn offers_of(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
) -> std::sync::mpsc::Receiver<net::Write> {
    let (lane, offers) = std::sync::mpsc::sync_channel(64);
    drop(std::mem::replace(
        &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
        lane.into(),
    ));
    offers
}

/// The shutdown with a CONNECT whose committed answer is in hand, past its
/// budget (`due`) or not yet, and a lower TLS connection, closed first,
/// whose close drains the inputs: the stop offers nothing. Every taken
/// CONNECT unanswered is latched before that first close and closed
/// `shutdown`; no frame is offered to its output.
fn shutdown_with_an_answer_in_hand(due: bool) {
    with_runtime(128, |runtime, directory| {
        let label = if due {
            "shutdown, due"
        } else {
            "shutdown, not yet due"
        };
        let (tls, mut tls_client) = tls_test_peer(runtime, directory);
        runtime
            .connect(tls, connect_packet(b"shutdown-tls"))
            .unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        let clock = crate::mono::Frozen::at(Instant::now());
        let (late, _client) = accepted_peer(runtime);
        assert!(
            tls < late,
            "{label}: the TLS connection is not closed first"
        );
        runtime
            .connect(late, connect_packet(b"shutdown-late"))
            .unwrap();
        let answer = intercept_open_answer(runtime, &clock, label, late);
        runtime.apply_control_response(answer).unwrap();
        let offers = offers_of(runtime, late);
        if due {
            let at = budget_end(runtime, late);
            clock.advance(at - clock.now());
        }
        runtime.shutdown_within(Duration::from_secs(5)).unwrap();
        drop(tls_read_to_end(&mut tls_client));
        assert_eq!(offers.try_iter().count(), 0, "{label}: frames offered");
        assert_eq!(closed_codes(directory, late), vec!["shutdown"], "{label}");
    });
}

/// Correction 3, as decided: the shutdown, begun with a CONNECT past its
/// budget whose committed answer is in hand, offers it nothing and closes
/// it `shutdown`.
#[test]
fn shutdown_decides_a_connect_past_its_budget_before_its_first_close() {
    shutdown_with_an_answer_in_hand(true);
}

/// Model `MConnectBudget`, configurations `released-shutdown-order` and
/// `mut-shutdown-unbatched`: a CONNECT not yet due whose committed answer
/// is in hand when the shutdown begins is latched with every other before
/// the first close, so the drain of a lower TLS connection's close offers
/// it nothing. Closes at shutdown cancel what is queued, as before.
#[test]
fn shutdown_offers_no_connack_to_a_connect_not_yet_due() {
    shutdown_with_an_answer_in_hand(false);
}

/// Model `MConnectBudget`, configuration `released-shutdown-expiry`: a
/// CONNECT held by a stalled reload, past its budget and withdrawable,
/// when the shutdown begins: the stop sends it no busy answer (none is
/// offered, none journalled) and closes it `shutdown`.
#[test]
fn shutdown_offers_no_busy_to_an_overdue_held_connect() {
    use super::reconcile_schedules::{ALICE, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "shutdown, held";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        let (held, _client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, held, b"shutdown-held");
        served_until(runtime, &clock, label, |r| r.reload_holds(held));
        let offers = offers_of(runtime, held);
        let at = budget_end(runtime, held);
        clock.advance(at - clock.now());
        runtime.reload.test_deferrals = 0;
        runtime.shutdown_within(Duration::from_secs(5)).unwrap();
        assert_eq!(offers.try_iter().count(), 0, "{label}: frames offered");
        let key = held.get().to_string();
        assert!(
            journal_of(directory, "connect_busy")
                .iter()
                .all(|r| r["connection"].as_str() != Some(key.as_str())),
            "{label}: a busy answer was journalled"
        );
        assert_eq!(closed_codes(directory, held), vec!["shutdown"], "{label}");
    });
}

/// Correction 4: a CONNECT past its budget whose open committed, with a
/// Will and a session of 600 s, its client's DISCONNECT (Session Expiry
/// Interval 60, reason 0x00) decoded behind it and unread: the close keeps
/// the DISCONNECT's facts. Reconciled, the session expires after 60 s and
/// the Will is not published.
#[test]
fn a_disconnect_decoded_behind_a_connect_past_its_budget_keeps_its_facts() {
    with_runtime(128, |runtime, directory| {
        let label = "disconnect behind";
        let client_id = b"disconnect-behind";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        let answer = intercept_open_answer(runtime, &clock, label, generation);
        client
            .write_all(&[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 60])
            .unwrap();
        let patience = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_incoming() {
            assert!(Instant::now() < patience, "{label}: not decoded");
            thread::sleep(Duration::from_millis(1));
        }
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended by the turn");
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation) && quiet(r)
        });
        assert_eq!(
            read_to_end(&mut client, label),
            Vec::<u8>::new(),
            "{label}: read"
        );
        assert_eq!(
            closed_codes(directory, generation),
            vec!["client_disconnect"],
            "{label}"
        );
        let (sessions, _, _, published) = held_of(directory, client_id);
        assert!(
            sessions.len() == 1
                && sessions[0].detached.is_some()
                && sessions[0].expiry == SessionExpiry::After(60)
                && published == 0,
            "{label}: the DISCONNECT's facts were lost: {sessions:?}, {published} published"
        );
    });
}

/// The stop keeps a decoded prefix's facts (record 0076): a committed open
/// with a Will and a session of 600 s, its answer in hand, its client's
/// DISCONNECT (Session Expiry Interval 0, reason 0x00) decoded behind it
/// and unread when the stop begins. Nothing is offered; the close is the
/// client's, its expiry override applied (no session kept) and its Will
/// not published.
#[test]
fn a_disconnect_decoded_behind_a_connect_keeps_its_facts_at_the_stop() {
    with_runtime(128, |runtime, directory| {
        let label = "disconnect behind, stop";
        let client_id = b"disconnect-behind-stop";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        let answer = intercept_open_answer(runtime, &clock, label, generation);
        client
            .write_all(&[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 0])
            .unwrap();
        let patience = Instant::now() + PATIENCE;
        while !runtime.peers[&generation].io.has_pending_incoming() {
            assert!(Instant::now() < patience, "{label}: not decoded");
            thread::sleep(Duration::from_millis(1));
        }
        let offers = offers_of(runtime, generation);
        runtime.apply_control_response(answer).unwrap();
        runtime.shutdown_within(Duration::from_secs(5)).unwrap();
        assert_eq!(offers.try_iter().count(), 0, "{label}: frames offered");
        assert_eq!(
            closed_codes(directory, generation),
            vec!["client_disconnect"],
            "{label}"
        );
        let (sessions, _, wills, published) = held_of(directory, client_id);
        assert!(
            sessions.is_empty() && wills.is_empty() && published == 0,
            "{label}: the DISCONNECT's facts were lost: {sessions:?}, {published} published"
        );
    });
}

/// Correction 5: a CONNECT held by a stalled reload, its connection idle
/// and its output held, reaches its budget, and nothing else happens. The
/// turn answers it busy and schedules it: its closing flush's fallback is
/// in the deadline index, and at that fallback it closes `server_busy`.
#[test]
fn a_busy_answer_past_its_budget_is_scheduled_with_no_other_event() {
    use super::reconcile_schedules::{ALICE, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "scheduled";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        let (held, _client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, held, b"scheduled");
        served_until(runtime, &clock, label, |r| r.reload_holds(held));
        runtime.peers[&held].io.wire_pause().hold_output(true);
        let at = budget_end(runtime, held);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .any(|(_, g, kind)| g == held && kind == PeerDeadline::CloseFlush),
            "{label}: its closing flush is not scheduled"
        );
        clock.advance(CLOSE_FLUSH_FALLBACK + Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            runtime
                .peers
                .get(&held)
                .is_none_or(|p| p.retire_code().is_some()),
            "{label}: not closed at its flush's fallback"
        );
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&held));
        assert_eq!(
            closed_codes(directory, held),
            vec!["server_busy"],
            "{label}"
        );
    });
}

/// The heap obligation: the turn's expiry is checked against every
/// connection. A CONNECT deadline never armed (a planted defect), its
/// password check's verdict queued, fails the turn past its budget
/// instead of letting the verdict advance it.
#[test]
fn a_connect_deadline_missing_from_the_index_fails_the_turn() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let planted = &crate::runtime::peer_deadlines::PLANTED;
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::NoConnect));
        let (generation, _client) = accepted_peer(runtime);
        let hashed = runtime.auth.pool_counts().0;
        runtime
            .wait_for_credentials(generation, alice(b"unindexed", codec::Version::V5))
            .unwrap();
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == hashed {
            assert!(Instant::now() < patience, "the check did not run");
            thread::sleep(Duration::from_millis(5));
        }
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.turn_at(clock.now()).unwrap();
        }))
        .err()
        .and_then(|payload| payload.downcast_ref::<String>().cloned());
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::None));
        assert!(
            failed
                .as_deref()
                .is_some_and(|m| m.contains("missing from the index")),
            "the missing deadline passed the turn: {failed:?}"
        );
    });
}

/// Minor 1: a success CONNACK the output refuses (full) is kept in the
/// box, its assigned ClientID with it. Offered again before the budget
/// ends, it carries the assigned ClientID; past the budget it is not
/// written at all.
#[test]
fn a_retained_success_keeps_its_assigned_client_id_on_both_sides_of_the_budget() {
    for past in [false, true] {
        with_runtime(128, |runtime, directory| {
            let label = if past { "past the budget" } else { "before it" };
            runtime.listeners[0].scope.allow_zero_length_clientid = Some(true);
            let clock = crate::mono::Frozen::at(Instant::now());
            let (generation, _client) = peer(runtime);
            let (lane, output) = std::sync::mpsc::sync_channel(1);
            lane.try_send(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: net::WriteReport::None,
                live: None,
            })
            .unwrap();
            let _original = std::mem::replace(
                &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
                lane.into(),
            );
            runtime
                .connect(
                    generation,
                    codec::Connect {
                        clean_start: true,
                        expiry: SessionExpiry::OnDisconnect,
                        ..connect_packet(b"")
                    },
                )
                .unwrap();
            served_until(runtime, &clock, label, |r| {
                r.peers[&generation].blocked_output().is_some()
            });
            assert_eq!(output.try_recv().unwrap().bytes.as_slice(), &[0xd0, 0]);
            if past {
                let at = budget_end(runtime, generation);
                clock.advance(at - clock.now());
            }
            runtime.turn_at(clock.now()).unwrap();
            if past {
                served_until(runtime, &clock, label, |r| {
                    !r.peers.contains_key(&generation)
                });
                assert!(output.try_recv().is_err(), "{label}: a CONNACK was offered");
                assert_eq!(
                    closed_codes(directory, generation),
                    vec!["connect_deadline"],
                    "{label}"
                );
            } else {
                let connack = output.try_recv().expect("the CONNACK");
                let bytes = connack.bytes.as_slice();
                assert_eq!(bytes[0], 0x20, "{label}: {bytes:02x?}");
                assert!(
                    bytes[2..].contains(&0x12),
                    "{label}: the CONNACK lost its assigned ClientID: {bytes:02x?}"
                );
            }
        });
    }
}

/// Minor 2: three CONNECTs held by a stalled reload, one of another
/// ClientID taken first, then two of one ClientID. The first is answered
/// busy at its budget; at the reload's end the two others are admitted in
/// their order: the later one takes the session over from the earlier.
#[test]
fn a_held_connect_expired_leaves_the_others_in_their_admission_order() {
    use super::reconcile_schedules::{ALICE, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "order";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        let (expired, _expired_client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, expired, b"order-other");
        served_until(runtime, &clock, label, |r| r.reload_holds(expired));
        clock.advance(Duration::from_secs(1));
        let (earlier, _earlier_client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, earlier, b"order-same");
        served_until(runtime, &clock, label, |r| r.reload_holds(earlier));
        let (later, mut later_client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, later, b"order-same");
        served_until(runtime, &clock, label, |r| r.reload_holds(later));
        let at = budget_end(runtime, expired);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, expired),
            "{label}: the first is not answered"
        );
        assert!(
            !ended(runtime, earlier) && !ended(runtime, later),
            "{label}: the others ended"
        );
        runtime.reload.test_deferrals = 0;
        let patience = Instant::now() + PATIENCE;
        while !runtime
            .peers
            .get(&later)
            .is_some_and(|p| p.connected && !p.pending)
            || runtime.peers.contains_key(&earlier)
        {
            assert!(
                Instant::now() < patience,
                "{label}: {:?}",
                runtime.reload_pages()
            );
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
            if clock.now() < at + Duration::from_millis(500) {
                clock.advance(Duration::from_millis(10));
            }
        }
        assert_eq!(
            closed_codes(directory, earlier),
            vec!["session_taken_over"],
            "{label}: the earlier CONNECT"
        );
        assert_eq!(read_frame(&mut later_client).1.get(1), Some(&0), "{label}");
    });
}

/// The client of `generation`, TLS, ends its input with the connection's
/// output held: it is retiring, or gone at once if the close that cancels its
/// transport finds it ended. A test that needs it unfinished holds that end
/// (`net::WirePause::hold_finish`).
fn tls_input_ended(
    runtime: &mut Runtime<'_>,
    clock: &crate::mono::Frozen,
    label: &str,
    generation: ConnectionGeneration,
    client: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
) -> crate::net::WirePause {
    let pause = runtime.peers[&generation].io.wire_pause();
    pause.hold_output(true);
    client.sock.shutdown(Shutdown::Write).unwrap();
    served_until(runtime, clock, label, |r| {
        r.peers
            .get(&generation)
            .is_none_or(|p| p.retire_code().is_some())
    });
    pause
}

/// The Will indexes' witness of the rule that a connection's first
/// terminal decision lets its CONNECT go everywhere it waits: a CONNECT
/// whose takeover began waits for its Will barrier when its client ends
/// its input; its connection, TLS with its output held, is retiring and
/// unfinished. Its waiter is gone at once from both Will indexes and holds
/// no drain barrier. With `retry`, the barrier had answered that a Will is
/// still owed (the waiter pending, a retry scheduled): past the retry's
/// instant the pump sends nothing again. Otherwise the barrier's answer,
/// read past the budget, advances nothing.
fn abandon_leaves_the_will_waiters(retry: bool) {
    with_runtime(128, |runtime, directory| {
        let label = if retry { "will retry" } else { "will answer" };
        let client_id = b"input-end-barrier";
        let (incumbent, _incumbent_client) =
            connected_version(runtime, client_id, codec::Version::V5);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut client) = tls_test_peer(runtime, directory);
        runtime.test_controls.hold_barrier_of = Some(successor);
        runtime
            .connect(successor, connect_packet(client_id))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        let mut late = runtime.test_controls.held_barrier.take();
        if retry {
            // The answer: a Will is still owed; the barrier is retried.
            drop(late.take());
            runtime
                .apply_control_response(ControlResponse::WillBarrier {
                    connection: successor,
                    result: Ok(Some((
                        SessionId::new(1),
                        mqttiumd_contract::will::WillState::Due(0),
                    ))),
                })
                .unwrap();
            assert!(
                awaits_its_will(runtime, successor),
                "{label}: the waiter is not pending"
            );
        }
        // Its transport, once ended, is held before it reads finished: the
        // connection stays retiring for every turn until the release.
        let (at_hold, release) = runtime.peers[&successor].io.wire_pause().hold_finish();
        let pause = tls_input_ended(runtime, &clock, label, successor, &mut client);
        assert!(
            !runtime.will_connects.contains_key(&successor),
            "{label}: the retiring connection still waits for its Will"
        );
        if retry {
            clock.advance(Duration::from_millis(200));
            runtime.turn_at(clock.now()).unwrap();
            assert!(
                runtime.test_controls.held_barrier.is_none(),
                "{label}: the barrier was sent again"
            );
        } else {
            let at = budget_end(runtime, successor);
            clock.advance(at - clock.now());
            runtime.turn_at(clock.now()).unwrap();
            at_hold.recv_timeout(PATIENCE).expect("the transport ended");
            runtime.turn_at(clock.now()).unwrap();
            assert!(
                runtime
                    .peers
                    .get(&successor)
                    .is_some_and(|p| p.retire_code().is_some()),
                "{label}: not retiring when the late answer comes"
            );
            runtime
                .apply_control_response(late.take().expect("held"))
                .unwrap();
            runtime.pump_will_connects().unwrap();
        }
        assert!(
            !runtime
                .lifecycle
                .all()
                .any(|w| w.connection == Some(successor))
                && !runtime.reload_holds(successor)
                && runtime
                    .owner
                    .lifecycle_op_for_connection(successor)
                    .is_none(),
            "{label}: the attempt was advanced"
        );
        runtime.test_controls.hold_barrier_of = None;
        drop(release);
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&successor) && quiet(r)
        });
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
    });
}

/// Model `MConnectBudget`, guards `mut-skip-will-answer` (and the earlier
/// `answer-unguarded`): the barrier's answer of a retiring takeover.
#[test]
fn abandon_on_input_end_leaves_the_will_waiters_at_once() {
    abandon_leaves_the_will_waiters(false);
}

/// Model `MConnectBudget`, guard `mut-skip-will-retry`: the due retry of
/// a retiring takeover's barrier.
#[test]
fn abandon_on_input_end_drops_a_due_will_retry() {
    abandon_leaves_the_will_waiters(true);
}

/// The reload's held set (model guard `mut-skip-held`): a TLS takeover
/// of alice's ClientID, its incumbent closed, is held by a stalled reload
/// when its client ends its input, the output held. At once the reload no
/// longer holds it, nor its ClientID; a chained reload whose file removes
/// alice, read when the first ends, carries nothing of it; no CONNACK is
/// written.
#[test]
fn abandon_on_input_end_leaves_the_reload_hold_at_once() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "reload hold";
        let client_id = b"abandon-held";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (incumbent, _incumbent_client) = incumbent_of(runtime, client_id, true);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (held, mut client) = tls_test_peer(runtime, directory);
        runtime.test_controls.hold_barrier_of = Some(held);
        runtime
            .wait_for_credentials(held, alice(client_id, codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        runtime.test_controls.hold_barrier_of = None;
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, label, |r| r.reload_holds(held));
        assert!(runtime.takeover_begun(held), "{label}: no takeover");
        let pause = tls_input_ended(runtime, &clock, label, held, &mut client);
        assert!(
            !runtime.reload_holds(held) && !runtime.reload_holds_client(client_id),
            "{label}: the retiring connection is still held"
        );
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.reload.test_deferrals = 0;
        served_through_reload(runtime, &clock, label, |r| {
            r.reload.event.is_none() && r.reload.pending.is_none()
        });
        assert!(
            !runtime.reload_holds(held)
                && runtime.owner.lifecycle_op_for_connection(held).is_none(),
            "{label}: carried into the next reload"
        );
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&held));
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
    });
}

/// The lifecycle queue (model guard `mut-skip-lifecycle`): a TLS
/// takeover's open waits unplanned, its incumbent closed, when its client
/// ends its input, the output held. At once its open is no longer queued,
/// nor its unsubmitted request kept; once planning resumes nothing is made
/// for it, and the incumbent's record is left as its own close wrote it.
#[test]
fn abandon_on_input_end_leaves_the_lifecycle_queue_at_once() {
    with_runtime(128, |runtime, directory| {
        let label = "lifecycle queue";
        let client_id = b"abandon-queued";
        let (incumbent, _incumbent_client) =
            connected_version(runtime, client_id, codec::Version::V5);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime.test_controls.hold_barrier_of = Some(generation);
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        runtime.test_controls.hold_lifecycle_plan = true;
        runtime.test_controls.hold_barrier_of = None;
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, label, |r| open_queued(r, generation));
        served_until(runtime, &clock, label, quiet_but_the_queue);
        let before = held_of(directory, client_id);
        let pause = tls_input_ended(runtime, &clock, label, generation, &mut client);
        assert!(
            !open_queued(runtime, generation)
                && !runtime
                    .session_requests
                    .values()
                    .any(|p| p.connection == generation && p.operation.is_none()),
            "{label}: the retiring connection's open still waits"
        );
        runtime.test_controls.hold_lifecycle_plan = false;
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation) && quiet(r)
        });
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
        assert_eq!(held_of(directory, client_id), before, "{label}: the store");
    });
}

/// Nothing is live in the lifecycle but what waits in its queue.
fn quiet_but_the_queue(runtime: &Runtime<'_>) -> bool {
    runtime.owner.lifecycle_count() == 0 && runtime.lifecycle_inflight.is_empty()
}

/// The password checks: a TLS CONNECT waits for its check, the workers
/// held, when its client ends its input, the output held. At once it no
/// longer waits and its source's slot is free; the check's verdict, once
/// the workers go on, advances nothing.
#[test]
fn abandon_on_input_end_leaves_the_password_check_at_once() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "password check";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let source = std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 7, 3));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.auth.allow_checks(Some(0));
        let (generation, mut client) = tls_test_peer(runtime, directory);
        runtime.peers.get_mut(&generation).unwrap().source = Some((source, 0).into());
        runtime
            .wait_for_credentials(generation, alice(b"abandon-check", codec::Version::V5))
            .unwrap();
        assert!(runtime.auth.is_waiting(generation), "{label}: not waiting");
        assert_eq!(runtime.auth.source_held(source), 1, "{label}");
        let pause = tls_input_ended(runtime, &clock, label, generation, &mut client);
        assert!(
            !runtime.auth.is_waiting(generation) && runtime.auth.source_held(source) == 0,
            "{label}: the retiring connection still holds its check"
        );
        runtime.auth.allow_checks(None);
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation)
        });
        assert!(
            tls_read_to_end(&mut client).is_empty(),
            "{label}: a CONNACK was read"
        );
        assert!(
            runtime
                .owner
                .lifecycle_op_for_connection(generation)
                .is_none()
                && !open_queued(runtime, generation),
            "{label}: the verdict advanced it"
        );
    });
}

/// Model `MConnectHeap`, guards `mut-stop-at-head` and `mut-drop-stash`:
/// the turn's expiry takes every due CONNECT entry, not only a head one,
/// and puts back the entries of other kinds it took out. An idle connection's Keep Alive
/// is due before a CONNECT's budget ends; that CONNECT's Will lookup
/// answer waits unread. The turn answers the CONNECT busy before the
/// answer can advance it.
#[test]
fn a_due_connect_behind_an_earlier_entry_of_another_kind_is_expired() {
    with_runtime(128, |runtime, directory| {
        let label = "behind the head";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (idle, mut idle_client) = peer(runtime);
        runtime
            .connect(
                idle,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"head-idle")
                },
            )
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.peers[&idle].connected && !r.peers[&idle].pending
        });
        assert_eq!(read_frame(&mut idle_client).0, 0x20, "{label}");
        let (generation, mut client) = peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(generation);
        runtime
            .connect(generation, connect_packet(b"head-late"))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        let at = budget_end(runtime, generation);
        clock.advance(at - clock.now());
        let (head, _, kind) = runtime.peer_deadlines.first().expect("an entry");
        assert!(
            head < at && kind != PeerDeadline::Connect,
            "{label}: the head is not an earlier entry of another kind: {kind:?}"
        );
        runtime.turn_at(clock.now()).unwrap();
        assert!(ended(runtime, generation), "{label}: not ended by the turn");
        runtime.test_controls.hold_barrier_of = None;
        let late = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(late).unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation)
        });
        assert_eq!(
            read_to_end(&mut client, label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the CONNECT's answer"
        );
        // The entry of the other kind, taken out and put back, is served.
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&idle));
        assert_eq!(closed_codes(directory, idle), vec!["keep_alive"], "{label}");
    });
}

/// The model's guard `one-pass`: two CONNECTs past their budget in one
/// turn, the first TLS with its open committed and its answer held (its
/// close drains the inputs), the second's open waiting in the lifecycle
/// queue, which may plan it again. Both are decided before either closes:
/// the second is withdrawn and answered busy, its open never planned by the
/// first's drain.
#[test]
fn two_connects_past_their_budget_are_decided_before_either_closes() {
    with_runtime(128, |runtime, directory| {
        let label = "two";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (tls, mut tls_client, late) = tls_draining_peer(runtime, directory, &clock, label);
        clock.advance(Duration::from_millis(1));
        let (queued, mut client) = peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(queued);
        runtime
            .connect(queued, connect_packet(b"two-queued"))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        runtime.test_controls.hold_lifecycle_plan = true;
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, label, |r| open_queued(r, queued));
        runtime.test_controls.hold_lifecycle_plan = false;
        let at = budget_end(runtime, queued);
        assert!(
            budget_end(runtime, tls) < at,
            "{label}: the TLS peer is not first"
        );
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, tls) && ended(runtime, queued),
            "{label}: not both ended"
        );
        assert!(
            runtime.owner.lifecycle_op_for_connection(queued).is_none()
                && !open_queued(runtime, queued),
            "{label}: the second's open was planned"
        );
        runtime.apply_control_response(late).unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&queued) && !r.peers.contains_key(&tls) && quiet(r)
        });
        assert_eq!(
            read_to_end(&mut client, label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the second's answer"
        );
        assert!(
            tls_read_to_end(&mut tls_client).is_empty(),
            "{label}: the TLS peer read"
        );
        assert_eq!(
            closed_codes(directory, tls),
            vec!["connect_deadline"],
            "{label}"
        );
    });
}

/// Model `MConnectHeap`, guards `mut-no-revalidate` and `mut-drop-stale`:
/// a CONNECT's index entry armed at its first instant, the deadline then
/// extended by its takeover's 2 s. The turn at the first instant checks
/// the entry again and does not expire it, and arms it again at the
/// extended instant, where the turn expires it.
#[test]
fn a_connect_deadline_extended_by_its_takeover_expires_at_its_extension() {
    with_runtime(128, |runtime, directory| {
        let label = "extended";
        let client_id = b"heap-extended";
        let (incumbent, _incumbent_client) =
            connected_version(runtime, client_id, codec::Version::V5);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(successor);
        runtime
            .connect(successor, connect_packet(client_id))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&incumbent) && r.test_controls.held_barrier.is_some()
        });
        assert!(runtime.takeover_begun(successor), "{label}: no takeover");
        let extended = budget_end(runtime, successor);
        // Its budget before the takeover's extension.
        let first = extended - CLOSE_FLUSH_FALLBACK;
        assert!(extended > first, "{label}: not extended");
        // Its entry is still at its first instant: the extension is
        // read when the entry comes due.
        assert!(
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .any(|(at, g, kind)| g == successor
                    && kind == PeerDeadline::Connect
                    && at < extended),
            "{label}: no entry at its first instant"
        );
        clock.advance(first - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !ended(runtime, successor),
            "{label}: expired at its first instant: {:?} {:?} {:?}",
            runtime
                .peers
                .get(&successor)
                .map(|p| (p.closing(), p.retire_code())),
            closed_codes(directory, successor),
            runtime.limits.settings.bounds.connect
        );
        assert!(
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .any(|(at, g, kind)| g == successor
                    && kind == PeerDeadline::Connect
                    && at >= extended - Duration::from_nanos(1)),
            "{label}: not armed again at its extension ({:?} after the first instant): {:?}",
            extended - first,
            runtime
                .peer_deadlines
                .entries(runtime.started)
                .filter(|(_, g, _)| *g == successor)
                .map(|(at, _, kind)| (at.saturating_duration_since(first), kind))
                .collect::<Vec<_>>()
        );
        clock.advance(extended - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, successor),
            "{label}: not expired at its extension"
        );
        runtime.test_controls.hold_barrier_of = None;
        if let Some(late) = runtime.test_controls.held_barrier.take() {
            runtime.apply_control_response(late).unwrap();
        }
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&successor)
        });
        assert_eq!(read_to_end(&mut client, label), Vec::<u8>::new(), "{label}");
        assert_eq!(
            closed_codes(directory, successor),
            vec!["connect_deadline"],
            "{label}"
        );
    });
}

/// The input end of a CONNECT not yet answered is its first terminal
/// decision for its unsubmitted work: a CONNECT whose Will lookup answered
/// clear has its open queued, unplanned; planning is let go just before
/// its client's end is delivered, and the drain the end performs (record
/// 0076: the inputs already queued are the connection's last) does not
/// submit that open. No operation is bound for it and the store is as it
/// was: no session, no Will.
#[test]
fn an_input_end_does_not_admit_an_unsubmitted_open() {
    with_runtime(128, |runtime, directory| {
        let label = "input end";
        let client_id = b"input-end-open";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = accepted_peer(runtime);
        runtime.test_controls.hold_lifecycle_plan = true;
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        served_until(runtime, &clock, label, |r| open_queued(r, generation));
        served_until(runtime, &clock, label, quiet_but_the_queue);
        let before = held_of(directory, client_id);
        runtime.test_controls.hold_lifecycle_plan = false;
        runtime.on_input_ended(generation, "eof").unwrap();
        assert!(
            runtime
                .owner
                .lifecycle_op_for_connection(generation)
                .is_none()
                && !runtime
                    .session_requests
                    .values()
                    .any(|p| p.connection == generation && p.operation.is_some()),
            "{label}: the open was submitted after the end"
        );
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation) && quiet(r)
        });
        assert_eq!(held_of(directory, client_id), before, "{label}: the store");
    });
}

/// Model `MConnectBudget`, configurations `released-victim-recheck` and
/// `mut-no-victim-recheck`: a reload's victims judged at their own turn.
/// Alice is removed while an established TLS connection of hers (A) and a
/// pending CONNECT of hers (B), whose open the store refused, are live;
/// B's refusal is in hand, unread, and B's output held. With A first, A's
/// close drains the inputs and queues B's refusal: that refusal won the
/// race and is flushed, never cancelled by B's turn in the selection. With
/// B first, B is closed by the reload before its refusal is read, which is
/// then dropped.
fn reload_victims_in_order(tls_first: bool) {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = if tls_first {
            "TLS victim first"
        } else {
            "pending victim first"
        };
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        // The pool gives a check up by the real clock: a slow machine must not
        // have B answered busy before its open.
        runtime.limits.settings.bounds.connect = PATIENCE;
        let clock = crate::mono::Frozen::at(Instant::now());
        let established = |runtime: &mut Runtime<'_>| {
            let (a, a_client) = tls_test_peer(runtime, directory);
            runtime
                .wait_for_credentials(a, alice(b"victim-tls", codec::Version::V5))
                .unwrap();
            served_until(runtime, &clock, label, |r| {
                r.peers.get(&a).is_some_and(|p| p.connected && !p.pending)
            });
            (a, a_client)
        };
        let early = tls_first.then(|| established(runtime));
        let (b, mut b_client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(b);
        runtime
            .wait_for_credentials(b, alice(b"victim-pending", codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        let lane = hold_control_lane(runtime);
        runtime.test_controls.hold_barrier_of = None;
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        let refusal = refused_by_the_store(runtime, &clock, label, b, &lane.1);
        runtime.writer.threaded_mut().control_sender = lane.0;
        let (a, mut a_client) = match early {
            Some(early) => early,
            None => established(runtime),
        };
        assert_eq!(tls_first, a < b, "{label}: the selection order");
        let pause = runtime.peers[&b].io.wire_pause();
        pause.hold_output(true);
        runtime.apply_control_response(refusal).unwrap();
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.turn_at(clock.now()).unwrap();
        pause.hold_output(false);
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&a) && !r.peers.contains_key(&b) && quiet(r)
        });
        drop(tls_read_to_end(&mut a_client));
        assert_eq!(
            closed_codes(directory, a),
            vec!["policy_reload"],
            "{label}: A"
        );
        if tls_first {
            assert_eq!(
                read_to_end(&mut b_client, label),
                busy_connack(codec::Version::V5, 0x97),
                "{label}: B's refusal"
            );
            assert_eq!(
                closed_codes(directory, b),
                vec!["session_refused"],
                "{label}: B"
            );
        } else {
            assert_eq!(
                read_to_end(&mut b_client, label),
                Vec::<u8>::new(),
                "{label}: B"
            );
            assert_eq!(
                closed_codes(directory, b),
                vec!["policy_reload"],
                "{label}: B"
            );
        }
    });
}

#[test]
fn a_refusal_queued_by_an_earlier_victims_close_is_flushed() {
    reload_victims_in_order(true);
}

#[test]
fn a_victim_closed_by_the_reload_drops_its_later_refusal() {
    reload_victims_in_order(false);
}

/// Minor 4: a chained reload refuses one held CONNECT and keeps the others
/// in their admission order. A stalled reload holds bob's CONNECT, then two
/// of alice's of one ClientID; the next reload removes bob. Bob's CONNECT
/// is refused; at that reload's end alice's two are released in their
/// order: the later one takes the session over from the earlier.
#[test]
fn a_chained_reload_keeps_the_admission_order_of_the_holds_it_carries() {
    use super::reconcile_schedules::{ALICE, BOB, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "carried order";
        configure(runtime, &write_config_of(directory, &[ALICE, BOB], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE, BOB],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        let (bob, _bob_client) = accepted_peer(runtime);
        runtime
            .wait_for_credentials(
                bob,
                codec::Connect {
                    credentials: codec::Credentials {
                        user_name: Some("bob".into()),
                        password: Some(zeroize::Zeroizing::new(b"b0b:pw$x".to_vec()).into()),
                        flagged: true,
                    },
                    ..connect_packet(b"carried-bob")
                },
            )
            .unwrap();
        served_until(runtime, &clock, label, |r| r.reload_holds(bob));
        let (earlier, _earlier_client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, earlier, b"carried-same");
        served_until(runtime, &clock, label, |r| r.reload_holds(earlier));
        let (later, mut later_client) = accepted_peer(runtime);
        alice_taken(runtime, &clock, label, later, b"carried-same");
        served_until(runtime, &clock, label, |r| r.reload_holds(later));
        // The next reload removes bob, read when the first ends.
        write_config_of(directory, &[ALICE], None);
        runtime.reload.request.raise();
        runtime.reload.test_deferrals = 0;
        served_through_reload(runtime, &clock, label, |r| {
            r.reload.event.is_none()
                && r.reload.pending.is_none()
                && r.peers
                    .get(&later)
                    .is_some_and(|p| p.connected && !p.pending)
                && !r.peers.contains_key(&earlier)
        });
        assert_eq!(
            closed_codes(directory, earlier),
            vec!["session_taken_over"],
            "{label}: the earlier CONNECT"
        );
        assert_eq!(read_frame(&mut later_client).1.get(1), Some(&0), "{label}");
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&bob));
        assert_eq!(closed_codes(directory, bob).len(), 1, "{label}: bob");
    });
}

/// Minor 5: the journal's `answered` says whether the refusal entered the
/// output. A client's Maximum Packet Size below the refusal's length: the
/// store's certain refusal is not written, `answered` is false, and the
/// connection is closed `session_refused` with nothing read.
#[test]
fn a_refusal_over_the_clients_maximum_is_journalled_unanswered() {
    with_runtime(128, |runtime, directory| {
        let label = "over the maximum";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (refused, mut client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(refused);
        runtime
            .connect(
                refused,
                codec::Connect {
                    max_packet_size: 3,
                    ..connect_packet(b"refused-small")
                },
            )
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some()
        });
        let lane = hold_control_lane(runtime);
        runtime.test_controls.hold_barrier_of = None;
        let answer = runtime.test_controls.held_barrier.take().expect("held");
        runtime.apply_control_response(answer).unwrap();
        let refusal = refused_by_the_store(runtime, &clock, label, refused, &lane.1);
        runtime.writer.threaded_mut().control_sender = lane.0;
        runtime.apply_control_response(refusal).unwrap();
        served_until(runtime, &clock, label, |r| !r.peers.contains_key(&refused));
        assert_eq!(read_to_end(&mut client, label), Vec::<u8>::new(), "{label}");
        let key = refused.get().to_string();
        let refusals: Vec<_> = journal_of(directory, "session_refused")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert!(
            refusals.len() == 1 && refusals[0]["details"]["answered"] == false,
            "{label}: {refusals:?}"
        );
        assert_eq!(
            closed_codes(directory, refused),
            vec!["session_refused"],
            "{label}"
        );
    });
}

/// An incumbent with a Session Expiry Interval and a Will, taken over by
/// a CONNECT that expires before its open: the takeover's close of the
/// incumbent detaches its session and publishes its Will, though its
/// successor never opens. The successor is closed silently.
#[test]
fn an_incumbent_taken_over_by_a_connect_that_expires_still_detaches_and_publishes_its_will() {
    with_runtime(128, |runtime, directory| {
        let label = "incumbent of an expired takeover";
        let client_id = b"expired-takeover".to_vec();
        let (incumbent, mut incumbent_client) = peer(runtime);
        runtime
            .connect(
                incumbent,
                will_connect(&client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty()
                && r.peers
                    .get(&incumbent)
                    .is_some_and(|p| p.connected && !p.pending)
        });
        assert_eq!(
            read_frame(&mut incumbent_client).1.get(1),
            Some(&0),
            "{label}"
        );
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut successor_client) = accepted_peer(runtime);
        runtime.test_controls.hold_barrier_of = Some(successor);
        runtime
            .connect(successor, connect_packet(&client_id))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.test_controls.held_barrier.is_some() && !r.peers.contains_key(&incumbent)
        });
        assert!(runtime.takeover_begun(successor), "{label}: no takeover");
        let late = runtime.test_controls.held_barrier.take().expect("held");
        runtime.test_controls.hold_barrier_of = None;
        let at = budget_end(runtime, successor);
        clock.advance(at - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, successor),
            "{label}: the successor is not ended"
        );
        runtime.apply_control_response(late).unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&successor) && quiet(r) && held_of(directory, &client_id).3 > 0
        });
        assert_eq!(
            closed_codes(directory, incumbent),
            vec!["session_taken_over"],
            "{label}: the incumbent"
        );
        assert_eq!(
            read_to_end(&mut successor_client, label),
            Vec::<u8>::new(),
            "{label}"
        );
        assert_eq!(
            closed_codes(directory, successor),
            vec!["connect_deadline"],
            "{label}: the successor"
        );
        let (sessions, _, wills, published) = held_of(directory, &client_id);
        assert!(
            sessions.len() == 1
                && sessions[0].detached.is_some()
                && sessions[0].expiry == SessionExpiry::After(600)
                && wills.is_empty()
                && published == 1,
            "{label}: {sessions:?} {wills:?} {published}"
        );
    });
}
