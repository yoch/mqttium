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
        runtime.hold_barrier_of = Some(generation);
    }
    runtime.hold_lifecycle_plan = state == State::OpenQueued;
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
        let answer_held = |r: &Runtime<'_>| r.held_barrier.is_some();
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
                runtime.hold_effects = state == State::OpenTaken;
                if state == State::OpenInWriterLane {
                    lane = Some(hold_control_lane(runtime));
                }
                let answer = runtime.held_barrier.take().expect("held");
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
    runtime.hold_lifecycle_plan = false;
    runtime.hold_effects = false;
    runtime.hold_barrier_of = None;
    if let Some((writers, _)) = lane {
        runtime.writer.threaded_mut().control_sender = writers;
    }
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
    if let Some(late) = runtime.held_barrier.take() {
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
        mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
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
            runtime.hold_barrier_of = Some(generation);
            let taken = clock.now();
            let mut attempt = will_connect(client_id, SessionExpiry::Never);
            attempt.version = version;
            attempt.clean_start = true;
            runtime.connect(generation, attempt).unwrap();
            served_until(runtime, &clock, &label, |r| r.held_barrier.is_some());
            if state == State::OpenQueued {
                runtime.hold_lifecycle_plan = true;
                let answer = runtime.held_barrier.take().expect("held");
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
            runtime.hold_lifecycle_plan = false;
            runtime.hold_barrier_of = None;
            if let Some(late) = runtime.held_barrier.take() {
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
        runtime.hold_barrier_of = Some(successor);
        let taken = clock.now();
        runtime
            .wait_for_credentials(successor, alice(client_id, codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&incumbent) && r.held_barrier.is_some()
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
        let answer = runtime.held_barrier.take().expect("held");
        // A second lookup's answer is held too.
        runtime.hold_barrier_of = Some(successor);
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
            while runtime.reload.event.is_some() || runtime.held_barrier.is_none() {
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
                    .filter(|p| !p.awaiting && p.retry_at > clock.now())
                    .map(|p| p.retry_at);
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
        runtime.hold_barrier_of = None;
        runtime.reload.test_deferrals = 0;
        if let Some(late) = runtime.held_barrier.take() {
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
        runtime.hold_barrier_of = Some(first);
        let taken = clock.now();
        runtime.connect(first, connect_packet(client_id)).unwrap();
        served_until(runtime, &clock, label, |r| r.held_barrier.is_some());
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
            runtime.held_barrier.is_some(),
            "{label}: the first's late answer was read"
        );
        let (kind, body) = served_frame(runtime, &mut second_client);
        assert_eq!((kind, body.get(1)), (0x20, Some(&0)), "{label}: CONNACK");
        runtime.hold_barrier_of = None;
        if let Some(late) = runtime.held_barrier.take() {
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
/// whose deadline has passed is not advanced by what the coordinator reads
/// late, its check's verdict or the end of the reload that held it. At its
/// deadline nothing was done for it: it is answered busy, and the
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
            // The store answers again; the coordinator reads the reload's
            // end past the deadline, before any judgment of it.
            runtime.reload.test_deferrals = 0;
            let patience = Instant::now() + PATIENCE;
            while runtime.reload.event.is_some() {
                assert!(
                    Instant::now() < patience,
                    "{label}: the reload did not end: {:?}",
                    runtime.reload_pages()
                );
                runtime.writer_results().unwrap();
                runtime.reload_progress(clock.now()).unwrap();
                thread::sleep(Duration::from_millis(1));
                // A deferred page waits for its retry.
                clock.advance(Duration::from_millis(50));
            }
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
        served_until(runtime, &clock, &label, |r| {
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

/// An open the lifecycle choice planned inside its budget, bumped back at
/// its step past the budget (`open_blocked_again`, its takeover blocked or
/// a reload under way), is not advanced: no incumbent of its ClientID is
/// closed for it, and it ends at its deadline.
#[test]
fn an_open_bumped_back_past_its_budget_does_not_displace_an_incumbent() {
    with_runtime(128, |runtime, _| {
        let label = "bumped back";
        let client_id = b"bumped-back";
        let (incumbent, _incumbent_client) =
            connected_version(runtime, client_id, codec::Version::V5);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (successor, mut client) = accepted_peer(runtime);
        // Its open waits in the lifecycle queue, then leaves it as a
        // planned open does before its step; the incumbent is not of its
        // Client Identifier at the CONNECT, so no takeover began for it.
        runtime.hold_barrier_of = Some(successor);
        runtime.hold_lifecycle_plan = true;
        let taken = clock.now();
        runtime
            .connect(successor, connect_packet(b"bumped-back-other"))
            .unwrap();
        served_until(runtime, &clock, label, |r| r.held_barrier.is_some());
        let answer = runtime.held_barrier.take().expect("held");
        runtime.hold_barrier_of = None;
        runtime.apply_control_response(answer).unwrap();
        served_until(runtime, &clock, label, |r| open_queued(r, successor));
        assert!(
            runtime.lifecycle.forget_open_of(successor),
            "{label}: not queued"
        );
        runtime.hold_lifecycle_plan = false;
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        let open = connect_packet(client_id);
        runtime
            .open_blocked_again(Input::OpenSessionAt {
                connection: successor,
                client_id: open.client_id,
                clean_start: open.clean_start,
                expiry: open.expiry,
                now: 0,
            })
            .unwrap();
        assert!(
            runtime.peers.get(&incumbent).is_some_and(|p| p.connected)
                && !ended(runtime, incumbent),
            "{label}: the incumbent was displaced"
        );
        // Nothing of it reached the owner and no takeover began: withdrawn,
        // answered busy.
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&successor)
        });
        assert_eq!(
            read_to_end(&mut client, label),
            busy_connack(codec::Version::V5, 0x89),
            "{label}: the successor's answer"
        );
        assert!(
            runtime.peers.get(&incumbent).is_some_and(|p| p.connected),
            "{label}: the incumbent was closed later"
        );
    });
}

/// Two reloads back to back: a CONNECT the first held is past its budget
/// when the first ends and the second, read then, removes its user. It is
/// answered as at its deadline while held (busy), never refused Not
/// authorized by the second.
#[test]
fn a_connect_held_past_its_budget_is_not_refused_by_a_chained_reload() {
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
        let taken = clock.now();
        runtime
            .wait_for_credentials(held, alice(b"chained-held", codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| r.reload_holds(held));
        // The second reload: alice removed.
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(
            runtime.reload.pending,
            "{label}: the second reload is not pending"
        );
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        // The first ends past the deadline, before any judgment of it.
        runtime.reload.test_deferrals = 0;
        let patience = Instant::now() + PATIENCE;
        while runtime.reload_holds(held) {
            assert!(
                Instant::now() < patience,
                "{label}: {:?}",
                runtime.reload_pages()
            );
            runtime.writer_results().unwrap();
            runtime.reload_progress(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
            clock.advance(Duration::from_millis(50));
        }
        let after_first = format!(
            "after the first: peer={:?} will_connects={} reload_event={} pending_reload={} waiting={} elapsed={:?}",
            runtime.peers.get(&held).map(|p| (
                p.connected,
                p.pending,
                p.closing().map(|c| c.0),
                p.cold.as_deref().map(|c| c.takeover_begun)
            )),
            runtime.will_connects.contains_key(&held),
            runtime.reload.event.is_some(),
            runtime.reload.pending,
            runtime.auth.is_waiting(held),
            clock.now() - taken,
        );
        // The second reload goes on: its deferred pages move with the clock.
        while runtime.peers.contains_key(&held) {
            assert!(Instant::now() < patience, "{label}: the held CONNECT stays");
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
            clock.advance(Duration::from_millis(50));
        }
        let read = read_to_end(&mut client, label);
        if read != busy_connack(codec::Version::V5, 0x89) {
            let key = held.get().to_string();
            let records: Vec<_> = std::fs::read_to_string(directory.join("events.jsonl"))
                .unwrap_or_default()
                .lines()
                .filter(|l| {
                    l.contains(&format!("\"connection\":\"{key}\"")) || l.contains("policy_reload")
                })
                .map(str::to_owned)
                .collect();
            panic!("{label}: the held CONNECT read {read:?}; {after_first}; journal: {records:#?}");
        }
    });
}

/// Where the committed open's answer, in hand in the deadline's turn, is
/// stepped relative to the deadline sweep.
#[derive(Clone, Copy, Debug)]
enum AnswerOrder {
    /// The turn's own order.
    Turn,
    /// A drain nested before the sweep (as an unrelated close's) steps it.
    NestedDrainFirst,
}

/// A CONNECT whose open committed, its answer read only in the turn past
/// its deadline: one rule whatever the order inside that turn. It is not
/// answered a success: its connection is closed silently
/// (`connect_deadline`) and its open reconciled.
fn a_committed_answer_past_the_deadline(order: AnswerOrder) {
    with_runtime(128, |runtime, directory| {
        let label = format!("{order:?}");
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        let taken = clock.now();
        runtime
            .connect(generation, connect_packet(b"committed-late"))
            .unwrap();
        let mut intercepted = Vec::new();
        let patience = Instant::now() + PATIENCE;
        while intercepted.is_empty() {
            assert!(Instant::now() < patience, "{label}: no committed open");
            runtime.connections_at(clock.now()).unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
                let mine = runtime.owner.lifecycle_op_for_connection(generation);
                match response {
                    ControlResponse::Lifecycle { operation, .. } if Some(operation) == mine => {
                        intercepted.push(response);
                    }
                    other => runtime.apply_control_response(other).unwrap(),
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        runtime
            .apply_control_response(intercepted.remove(0))
            .unwrap();
        if let AnswerOrder::NestedDrainFirst = order {
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
        }
        runtime.turn_at(clock.now()).unwrap();
        served_until(runtime, &clock, &label, |r| {
            !r.peers.contains_key(&generation)
        });
        assert_eq!(
            read_to_end(&mut client, &label),
            Vec::<u8>::new(),
            "{label}: read"
        );
        let key = generation.get().to_string();
        let closed: Vec<_> = journal_of(directory, "connection_closed")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert_eq!(closed.len(), 1, "{label}: {closed:?}");
        assert_eq!(closed[0]["details"]["code"], "connect_deadline", "{label}");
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

/// A reload that starts while a CONNECT past its budget waits for the Will
/// lookup of its ClientID, its user removed by the new file: the CONNECT is
/// expired as at its deadline (busy, withdrawn from its lookup), not closed
/// by the file.
#[test]
fn a_fresh_reload_does_not_close_a_connect_past_its_budget() {
    use super::reconcile_schedules::{ALICE, alice, configure, write_config_of};
    with_runtime(128, |runtime, directory| {
        let label = "fresh reload";
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        runtime.hold_barrier_of = Some(generation);
        let taken = clock.now();
        runtime
            .wait_for_credentials(generation, alice(b"fresh-reload", codec::Version::V5))
            .unwrap();
        served_until(runtime, &clock, label, |r| r.held_barrier.is_some());
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        write_config_of(directory, &[], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        runtime.hold_barrier_of = None;
        if let Some(late) = runtime.held_barrier.take() {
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

/// The committed-answer case with a persistent session (finite expiry) and
/// a Will, its answer stepped by a nested drain past the deadline: what the
/// store holds once the turn is quiet (the session attached or detached,
/// the Will armed or published), and whether a reconnect of the same
/// ClientID is served.
#[test]
fn a_committed_persistent_open_with_a_will_read_past_the_deadline_leaves_the_store_consistent() {
    with_runtime(128, |runtime, directory| {
        let label = "persistent with a Will";
        let client_id = b"committed-late-will";
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        let taken = clock.now();
        runtime
            .connect(
                generation,
                will_connect(client_id, SessionExpiry::After(600)),
            )
            .unwrap();
        let mut intercepted = Vec::new();
        let patience = Instant::now() + PATIENCE;
        while intercepted.is_empty() {
            assert!(Instant::now() < patience, "{label}: no committed open");
            runtime.connections_at(clock.now()).unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            while let Ok(response) = runtime.writer.threaded_mut().control_receiver.try_recv() {
                let mine = runtime.owner.lifecycle_op_for_connection(generation);
                match response {
                    ControlResponse::Lifecycle { operation, .. } if Some(operation) == mine => {
                        intercepted.push(response);
                    }
                    other => runtime.apply_control_response(other).unwrap(),
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        clock.advance(taken + CONNECT_DEADLINE + Duration::from_nanos(1) - clock.now());
        runtime
            .apply_control_response(intercepted.remove(0))
            .unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        served_until(runtime, &clock, label, |r| {
            !r.peers.contains_key(&generation) && quiet(r)
        });
        let read = read_to_end(&mut client, label);
        let (sessions, _, wills, published) = held_of(directory, client_id);
        let key = generation.get().to_string();
        let closed: Vec<_> = super::reconcile_schedules::journal_of(directory, "connection_closed")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .map(|r| r["details"]["code"].clone())
            .collect();
        let states: Vec<_> = sessions
            .iter()
            .map(|s| {
                format!(
                    "state={:?} detached={:?} expiry={:?}",
                    s.state,
                    s.detached.is_some(),
                    s.expiry
                )
            })
            .collect();
        eprintln!(
            "EVIDENCE {label}: read={read:?} closed={closed:?} sessions={states:?} wills_armed={} wills_published={published}",
            wills.len()
        );
        // A reconnect of the same ClientID.
        let (again, mut again_client) = accepted_peer(runtime);
        runtime
            .connect(again, connect_packet_expiring_at(client_id, 600))
            .unwrap();
        served_until(runtime, &clock, label, |r| {
            r.peers
                .get(&again)
                .is_some_and(|p| p.connected && !p.pending)
                || !r.peers.contains_key(&again)
        });
        let frame = served_frame(runtime, &mut again_client);
        eprintln!("EVIDENCE {label}: reconnect CONNACK {:?}", frame);
        assert_eq!(frame.0, 0x20, "{label}: the reconnect was not answered");
        assert_eq!(
            frame.1.get(1),
            Some(&0),
            "{label}: the reconnect was refused"
        );
        let (sessions, _, _, _) = held_of(directory, client_id);
        eprintln!(
            "EVIDENCE {label}: after the reconnect sessions={:?}",
            sessions
                .iter()
                .map(|s| format!("state={:?} detached={:?}", s.state, s.detached.is_some()))
                .collect::<Vec<_>>()
        );
    });
}

fn connect_packet_expiring_at(client_id: &[u8], seconds: u32) -> codec::Connect {
    codec::Connect {
        clean_start: false,
        expiry: SessionExpiry::After(seconds),
        ..connect_packet(client_id)
    }
}
