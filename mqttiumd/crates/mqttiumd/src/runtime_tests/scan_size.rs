//! What a stop, the close of one connection and the open of another visit
//! in the coordinator's tables, at two sizes of what the others hold.
//! Counted in rows on the real runtime (`note_end_visited`), never timed.
use super::session_end_size::{hold_others, hold_unacknowledged, opened};
use super::*;
use mqttiumd_contract::ids::{EffectId, EffectSeq};

/// More than what one stop, close or open visits, less than what any one
/// table of the others holds.
const OWN_ROWS: u64 = 10;
const OTHERS: u64 = 1_000;

fn visited(runtime: &mut Runtime<'_>, run: impl FnOnce(&mut Runtime<'_>)) -> u64 {
    let before = END_VISITED.with(std::cell::Cell::get);
    run(runtime);
    END_VISITED.with(std::cell::Cell::get) - before
}

/// The stop asks at every turn whether every session is settled: the
/// answer does not visit them.
#[test]
fn a_stop_visits_no_settled_session() {
    let mut rows = Vec::new();
    for others in [0, OTHERS] {
        with_runtime(128, |runtime, _| {
            let _stopping = opened(runtime, "stopping", SessionExpiry::After(60));
            hold_others(runtime, others);
            rows.push(visited(runtime, |runtime| {
                runtime.shutdown_sessions(PATIENCE).unwrap();
            }));
            assert_eq!(runtime.sessions.len(), 1 + usize::try_from(others).unwrap());
        });
    }
    println!("rows visited by a stop among 0 and {OTHERS} detached sessions: {rows:?}");
    assert!(
        rows.iter().all(|rows| *rows <= OWN_ROWS),
        "a stop visited {rows:?} rows among 0 and {OTHERS} detached sessions"
    );
}

/// `count` frames sent to `connection` whose write is not reported yet.
/// Its transport does not hold them: nothing below ends them.
fn hold_frames(runtime: &mut Runtime<'_>, connection: ConnectionKey, count: u64) {
    for n in 0..count {
        let id = EffectId {
            epoch: runtime.epoch,
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(1_000_000 + n),
        };
        runtime.frames.insert(
            id,
            PendingFrame {
                connection,
                kind: FrameKind::Publish0,
                packet_id: None,
                receive_serial: None,
                terminal: None,
                wire_released: false,
                was_retained: false,
                before: FrameLink::NONE,
            },
        );
    }
}

/// A connection closes with one frame of its own in flight, among those of
/// another connection: the close and the turn that follows visit its own.
#[test]
fn a_close_visits_no_frame_of_another_connection() {
    let mut rows = Vec::new();
    for others in [0, OTHERS] {
        with_runtime(128, |runtime, _| {
            runtime.limits.frames = 4_096;
            runtime.limits.terminal_inputs = 16_384;
            let (staying, _socket) = opened(runtime, "staying", SessionExpiry::Never);
            let (closing, _closing_socket) = opened(runtime, "closing", SessionExpiry::Never);
            until(runtime, |r| {
                r.session_requests.is_empty() && r.frames.is_empty()
            });
            let session = runtime.peers[&staying].session.unwrap();
            hold_frames(
                runtime,
                ConnectionKey {
                    session,
                    generation: staying,
                },
                others,
            );
            // A PINGRESP of its own, sent and not collected.
            runtime.packet(closing, 0xc0, vec![]).unwrap();
            runtime.drain_inputs().unwrap();
            runtime.dispatch().unwrap();
            let held = usize::try_from(others).unwrap();
            assert_eq!(runtime.frames.len(), held + 1, "its PINGRESP is in flight");
            rows.push(visited(runtime, |runtime| {
                runtime.close(closing, "test_end").unwrap();
                until(runtime, |r| !r.peers.contains_key(&closing));
                pump(runtime);
            }));
            assert_eq!(runtime.frames.len(), held, "only its own frame is answered");
        });
    }
    println!("rows visited by a close among 0 and {OTHERS} frames: {rows:?}");
    assert!(
        rows.iter().all(|rows| *rows <= OWN_ROWS),
        "one close visited {rows:?} rows among 0 and {OTHERS} frames of another connection"
    );
}

/// A client connects, its connection closes, another is refused while it
/// waits: each finds its own request among the CONNECTs that wait.
#[test]
fn a_connect_and_a_close_visit_no_request_of_another_connection() {
    let mut rows = Vec::new();
    for others in [0, OTHERS] {
        with_runtime(128, |runtime, _| {
            runtime.limits.connections = 4_096;
            for n in 0..others {
                let sequence = runtime.next_session_request + 1;
                runtime.next_session_request = sequence;
                let client = format!("waiting-{n}");
                runtime.session_requests.insert(
                    sequence,
                    PendingSession {
                        client_id: SharedBytes::copy_from(client.as_bytes(), BOUNDS.max_client_id)
                            .unwrap(),
                        connection: ConnectionGeneration::new(1_000_000 + n),
                        operation: None,
                        close_intent: None,
                    },
                );
            }
            let waiting = usize::try_from(others).unwrap();
            rows.push(visited(runtime, |runtime| {
                let (first, _socket) = opened(runtime, "first", SessionExpiry::Never);
                until(runtime, |r| r.session_requests.len() == waiting);
                runtime.close(first, "test_end").unwrap();
                until(runtime, |r| !r.peers.contains_key(&first));
                // Closed before its open is submitted.
                let (second, _socket) = peer(runtime);
                runtime.connect(second, connect_packet(b"second")).unwrap();
                runtime.close(second, "test_end").unwrap();
                until(runtime, |r| {
                    !r.peers.contains_key(&second) && r.session_requests.len() == waiting
                });
            }));
        });
    }
    println!("rows visited by an open and two closes among 0 and {OTHERS} requests: {rows:?}");
    assert!(
        rows.iter().all(|rows| *rows <= 2 * OWN_ROWS),
        "an open and two closes visited {rows:?} rows among 0 and {OTHERS} waiting CONNECTs"
    );
}

/// Open connections of other clients: each is a socket of the test.
const CONNECTED: u64 = 64;

/// A listener with a bound of its own accepts a connection: it knows how
/// many it holds.
#[test]
fn an_accept_visits_no_open_connection() {
    let mut rows = Vec::new();
    for others in [0, CONNECTED] {
        with_runtime(128, |runtime, _| {
            runtime.limits.connections = 4_096;
            runtime.limits.closing_inputs = 16_384;
            runtime.listeners = ListenerRuntime::single(None);
            let bound = usize::try_from(others).unwrap() + 1;
            runtime.listeners[0].max_connections = Some(bound);
            let _open: Vec<_> = (0..others).map(|_| peer(runtime)).collect();
            let (_client, server) = test_connection();
            let (_refused, over) = test_connection();
            let on = crate::security::ListenerId(0);
            rows.push(visited(runtime, |runtime| {
                assert!(runtime.accept(on, server).unwrap(), "within its bound");
            }));
            assert!(!runtime.accept(on, over).unwrap(), "past its bound");
        });
    }
    println!("rows visited by an accept among 0 and {CONNECTED} connections: {rows:?}");
    assert!(
        rows.iter().all(|rows| *rows <= OWN_ROWS),
        "one accept visited {rows:?} rows among 0 and {CONNECTED} open connections"
    );
}

/// Several connections close in one pass, among the results of the frames
/// of another one that wait to be applied: each result is visited once,
/// however many connections close.
#[test]
fn closes_visit_the_results_of_another_connection_once() {
    const CLOSES: u64 = 20;
    with_runtime(128, |runtime, _| {
        runtime.limits.connections = 4_096;
        runtime.limits.closing_inputs = 16_384;
        let (staying, _socket) = opened(runtime, "staying", SessionExpiry::Never);
        let closing: Vec<_> = (0..CLOSES)
            .map(|n| opened(runtime, &format!("closing-{n}"), SessionExpiry::Never))
            .collect();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty() && r.terminal_inputs.is_empty()
        });
        let connection = ConnectionKey {
            session: runtime.peers[&staying].session.unwrap(),
            generation: staying,
        };
        for n in 0..OTHERS {
            runtime.terminal_inputs.push_back(Input::FrameResult {
                effect: EffectId {
                    epoch: runtime.epoch,
                    owner: LogicalOwnerId::new(0),
                    sequence: EffectSeq::new(1_000_000 + n),
                },
                connection,
                progress: FrameProgress::Started,
            });
        }
        let rows = visited(runtime, |runtime| {
            for (generation, _) in &closing {
                runtime.close(*generation, "test_end").unwrap();
            }
        });
        assert_eq!(
            runtime.terminal_inputs.len(),
            usize::try_from(OTHERS).unwrap(),
            "the results of the connection that stays still wait"
        );
        runtime.terminal_inputs.clear();
        println!("rows visited by {CLOSES} closes among {OTHERS} results: {rows}");
        assert!(
            rows <= OTHERS + CLOSES * OWN_ROWS,
            "{CLOSES} closes visited {rows} rows among {OTHERS} results of another connection"
        );
    });
}

/// Expired messages leave, and a frame that did not start is reported,
/// among the deliveries another client has not acknowledged.
#[test]
fn an_expiry_and_an_unsent_frame_visit_no_delivery_in_flight() {
    with_runtime(128, |runtime, _| {
        let _clients = hold_unacknowledged(runtime);
        let held = runtime.outgoing_bindings.len();
        assert!(held as u64 > 2 * OWN_ROWS);
        let expiry = visited(runtime, |runtime| {
            runtime.message_expiry_input = Some(Input::MessagesExpired {
                deliveries: BoundedVec::from_slice(&[], 1).unwrap(),
            });
            runtime.drain_inputs().unwrap();
            assert!(runtime.message_expiry_input.is_none(), "applied");
        });
        assert_eq!(runtime.outgoing_bindings.len(), held);
        let (&key, &target) = runtime.outgoing_bindings.iter().next().unwrap();
        let frame = PendingFrame {
            connection: key.0,
            kind: FrameKind::Publish,
            packet_id: Some(key.1.get()),
            receive_serial: None,
            terminal: None,
            wire_released: false,
            was_retained: false,
            before: FrameLink::NONE,
        };
        let unsent = visited(runtime, |runtime| {
            runtime.unbind_unsent(target.frame, &frame)
        });
        assert_eq!(runtime.outgoing_bindings.len(), held - 1);
        assert!(!runtime.outgoing_bindings.contains_key(&key));
        println!("rows visited among {held} deliveries in flight: {expiry}, {unsent}");
        assert!(
            expiry <= OWN_ROWS && unsent <= OWN_ROWS,
            "an expiry and an unsent frame visited {expiry} and {unsent} rows among {held}"
        );
    });
}
