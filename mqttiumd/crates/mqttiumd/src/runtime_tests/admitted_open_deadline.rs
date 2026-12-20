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
/// Session Present 0, then the close.
const OWED_AT_THE_DEADLINE: [(State, codec::Version, Option<u8>); 14] = [
    (State::LookupQueued, codec::Version::V5, None),
    (State::LookupQueued, codec::Version::V311, None),
    (State::LookupAnswerHeld, codec::Version::V5, None),
    (State::LookupAnswerHeld, codec::Version::V311, None),
    (State::OpenQueued, codec::Version::V5, None),
    (State::OpenQueued, codec::Version::V311, None),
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
                            _ => lane.as_ref().is_some_and(|(_, l)| l.ready_to_receive()),
                        }
                });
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
                        match response {
                            ControlResponse::Lifecycle { .. } => intercepted.push(response),
                            other => runtime.apply_control_response(other).unwrap(),
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    matches!(
                        intercepted[0],
                        ControlResponse::Lifecycle {
                            reply: StoreReply::Outcome(StoreOutcome::Committed(_)),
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
        // The visits of the connections only: nothing else moves.
        let ns = Duration::from_nanos(1);
        for (at, closed) in [
            (taken + CONNECT_DEADLINE, false),
            (taken + CONNECT_DEADLINE + ns, true),
        ] {
            clock.advance(at - clock.now());
            runtime.connections_at(clock.now()).unwrap();
            assert_eq!(
                ended(runtime, generation),
                closed,
                "{label}: {:?} after the take",
                at - taken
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
