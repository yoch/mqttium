//! The read of the Will inventory that a committed Will asks for, when the
//! control lane has no room for it: deadlines due in the pass that reads
//! the answer take every place. The read stays owed and is asked for once
//! the lane and the session lifecycle leave it a turn; the next Will is
//! published once.
use super::fenced_end::{fence_pending_end, step};
use super::fenced_will::published;
use super::*;
use crate::writer::CONTROL_QUEUE;
use mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;

/// Fenced session ends that wait to be issued again: one more would hold
/// every new lifecycle operation.
const FENCED: usize = MAX_CONCURRENT_SESSION_OPENS - 1;

/// A client connected with `connect`, no Keep Alive, its CONNACK read.
fn opened(runtime: &mut Runtime<'_>, connect: codec::Connect) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    (generation, client)
}

/// Passes until `condition` holds.
#[track_caller]
fn reached(runtime: &mut Runtime<'_>, what: &str, condition: impl Fn(&Runtime<'_>) -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !condition(runtime) {
        assert!(
            Instant::now() < deadline,
            "{what}: {}",
            runtime.rest_report()
        );
        pump(runtime);
        thread::sleep(Duration::from_millis(1));
    }
}

/// The writer's next answer for `operation`, not applied; the others are.
fn answer_of(runtime: &mut Runtime<'_>, operation: OperationId) -> ControlResponse {
    loop {
        let response = next_control_reply(runtime);
        if matches!(&response, ControlResponse::Lifecycle { operation: answered, .. }
            if *answered == operation)
        {
            return response;
        }
        runtime.apply_control_response(response).unwrap();
        runtime.drain_inputs().unwrap();
    }
}

/// Fifteen fenced ends and sixteen opens wait for their deadlines, and so
/// does a Will whose first answer was undecided. All thirty-two are due in
/// the pass that reads the Will's resolution, which commits it with another
/// Will behind it in the inventory: the lane is full when that answer is
/// applied. The run goes on, and once the operations are over the second
/// Will is published, once.
#[test]
fn a_committed_will_whose_next_read_finds_the_control_lane_full_leaves_it_owed() {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_layout(128, writer, Hooks::default(), |runtime, directory| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (watcher, mut received) = opened(runtime, connect_packet(b"watcher"));
        let topic = b"atelier/sensor/status";
        let mut subscribe = vec![0, 1, 0, 0, topic.len() as u8];
        subscribe.extend_from_slice(topic);
        subscribe.push(1);
        runtime.packet(watcher, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut received).0, 0x90);
        // Two connections with a Will are lost together: both Wills are in
        // the inventory when the first is read.
        let lost = [b"first", b"other"].map(|name| {
            let (generation, client) = opened(runtime, will_connect(name, SessionExpiry::Never));
            let will = runtime.sessions[name.as_slice()].opened_by.unwrap();
            (generation, client, will)
        });
        // The read owed since the start is made at its throttle.
        clock.advance(Duration::from_millis(100));
        until(runtime, |r| {
            r.owner.outbox_is_empty()
                && r.inflight.is_empty()
                && !r.owner.will_discovery_owed()
                && !r.owner.will_status().reading
        });
        gate.close();
        for (generation, ..) in &lost {
            runtime.close(*generation, "test_close").unwrap();
        }
        until(runtime, |r| r.lifecycle_inflight.len() == 2);
        // The ends, the read of the inventory, then the first Will.
        gate.grant();
        until(runtime, |r| r.will_reads.is_some());
        gate.grant();
        until(runtime, |r| r.owner.will_dispatch().is_some());
        let (first, _) = runtime.owner.will_dispatch().expect("the Will is admitted");
        // Its answer is undecided; the resolution its deadline asks for
        // finds it committed. That answer is kept.
        gate.free();
        let ControlResponse::Lifecycle {
            effect,
            operation,
            permit,
            ..
        } = answer_of(runtime, first)
        else {
            unreachable!("an answer of the Will");
        };
        runtime
            .apply_control_response(ControlResponse::Lifecycle {
                effect,
                operation,
                reply: StoreReply::Outcome(StoreOutcome::PendingOrUnknown),
                permit,
            })
            .unwrap();
        runtime.drain_inputs().unwrap();
        let resolution = Duration::from_secs(10);
        clock.advance(resolution);
        runtime.turn_at(clock.now()).unwrap();
        let committed = answer_of(runtime, first);
        assert!(
            matches!(
                &committed,
                ControlResponse::Lifecycle {
                    reply: StoreReply::Outcome(StoreOutcome::Committed(
                        CommitFacts::WillPublished { will, .. }
                    )),
                    ..
                } if *will == lost[0].2
            ),
            "the resolution does not find the first Will committed"
        );
        // Fifteen session ends, each fenced before it is executed.
        let mut clients = Vec::new();
        for n in 0..FENCED {
            let name = format!("fenced-{n}");
            let (generation, client) = opened(runtime, connect_packet(name.as_bytes()));
            clients.push(client);
            let session = runtime.sessions[name.as_bytes()].clone();
            let observed_at = runtime.session_now().unwrap();
            step(
                runtime,
                Input::DetachSession {
                    connection: ConnectionKey {
                        session: session.id,
                        generation,
                    },
                    opened_by: session.opened_by,
                    expiry: SessionExpiry::Never,
                    observed_at,
                },
            );
            fence_pending_end(runtime);
            reached(runtime, "the fenced command is answered", |r| {
                r.owner.outbox_is_empty() && r.lifecycle_inflight.is_empty()
            });
        }
        // Sixteen opens the writer does not answer.
        gate.close();
        for n in 0..MAX_CONCURRENT_SESSION_OPENS {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(format!("opening-{n}").as_bytes())
            };
            runtime.connect(generation, connect).unwrap();
            clients.push(client);
        }
        for _ in 0..8 {
            pump(runtime);
        }
        // Their questions about a stored Will, answered first.
        gate.grant();
        reached(runtime, "sixteen opens are submitted", |r| {
            r.lifecycle_inflight.len() == MAX_CONCURRENT_SESSION_OPENS
        });
        assert_eq!(
            runtime.owner.lifecycle_count(),
            MAX_CONCURRENT_SESSION_OPENS
        );
        clock.advance(resolution);
        let now = clock.now();
        let due = runtime.timers.iter().filter(|(_, at)| *at <= now).count();
        assert!(due >= CONTROL_QUEUE, "{due} deadlines fill the lane");
        assert!(runtime.control_inputs.is_empty());
        runtime.apply_control_response(committed).unwrap();
        runtime
            .turn_at(now)
            .expect("the read that finds no room is not asked for in this pass");
        assert!(!runtime.owner.will_operation_is_live(first));
        assert!(runtime.owner.will_discovery_owed(), "the read is forgotten");
        assert_eq!(published(directory, lost[1].2), 0);
        // The writer answers: the operations end, and the read is made.
        gate.free();
        let mut payloads = Vec::new();
        let mut serve = |runtime: &mut Runtime<'_>, payloads: &mut Vec<Vec<u8>>| {
            clock.advance(Duration::from_millis(1));
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
            received.set_nonblocking(true).unwrap();
            let readable = matches!(received.peek(&mut [0u8; 1]), Ok(1..));
            received.set_nonblocking(false).unwrap();
            if readable {
                let (kind, body) = read_frame(&mut received);
                assert_eq!(kind, 0x32, "{body:?}");
                payloads.push(body);
            }
        };
        let deadline = Instant::now() + PATIENCE;
        while payloads.len() < 2 || runtime.owner.session_status().lifecycle_pending {
            assert!(
                Instant::now() < deadline,
                "the next Will is not published: {} received, {}",
                payloads.len(),
                runtime.rest_report()
            );
            serve(runtime, &mut payloads);
        }
        for _ in 0..300 {
            serve(runtime, &mut payloads);
        }
        assert_eq!(payloads.len(), 2, "each Will is received once");
        for (.., will) in &lost {
            assert_eq!(published(directory, *will), 1);
        }
        assert!(!runtime.owner.will_discovery_owed());
        drop(clients);
    });
}
