//! A Will among clients that connect without pause, on the real writer. Its
//! read starts beside their opens; once read, it waits for those with the
//! store and holds the others: it leaves whatever the flow. A subscription
//! that waits for one Will is not passed by the next.
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// `test` on a durable store whose writer answers at the turns of the gate.
fn gated(test: impl FnOnce(&mut Runtime<'_>, &TurnGate)) {
    let gate = Arc::new(TurnGate::default());
    let writer = TestWriter::DurableGated(Arc::clone(&gate));
    with_runtime_sessions(128, 128, writer, Hooks::default(), |runtime, _| {
        runtime.set_limits(Limits::new(128));
        test(runtime, &gate);
        gate.free();
    });
}

/// `sensor`, connected, with a Will.
fn sensor(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..will_connect(b"sensor", SessionExpiry::After(600))
    };
    runtime.connect(generation, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    (generation, client)
}

/// The CONNECT of a new client.
fn newcomer(runtime: &mut Runtime<'_>, n: usize) -> TcpStream {
    let (generation, client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(format!("newcomer-{n}").as_bytes())
    };
    runtime.connect(generation, connect).unwrap();
    client
}

/// `name`, connected. The store is told when its connection ends: its
/// session is kept for ten minutes from then.
fn leaver(runtime: &mut Runtime<'_>, name: &str) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry: SessionExpiry::After(600),
        ..connect_packet(name.as_bytes())
    };
    runtime.connect(generation, connect).unwrap();
    assert_eq!(served_frame(runtime, &mut client).0, 0x20);
    (generation, client)
}

fn subscribe(runtime: &mut Runtime<'_>, client: ConnectionGeneration) {
    let mut body = vec![0, 1, 0, 0, TOPIC.len() as u8];
    body.extend_from_slice(TOPIC);
    body.push(1);
    runtime.packet(client, 0x82, body).unwrap();
}

/// The session commands with the store.
fn in_flight(runtime: &Runtime<'_>) -> usize {
    (runtime.lifecycle_inflight.values())
        .filter(|id| runtime.owner.lifecycle_operation_is_live(**id))
        .count()
}

/// The answers of the store are not taken any more, until `take_answers`.
fn leave_answers(runtime: &mut Runtime<'_>) {
    runtime.force_result_slots = Some(|input| matches!(input, Input::StoreResult { .. }));
}

fn take_answers(runtime: &mut Runtime<'_>) {
    runtime.force_result_slots = None;
    runtime.control_inputs.forget_refusals();
}

fn publishing(runtime: &Runtime<'_>) -> bool {
    runtime.owner.will_status().admission_pending
}

/// Each session end is with the store before the answer to the one ahead is
/// taken.
#[test]
fn a_will_goes_while_session_ends_overlap_without_pause() {
    const ENDS: usize = 16;
    gated(|runtime, gate| {
        let mut leaving: Vec<_> = (0..ENDS)
            .map(|n| leaver(runtime, &format!("leaving-{n}")))
            .collect();
        let (dying, _client) = sensor(runtime);
        gate.close();
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        while !publishing(runtime) {
            leave_answers(runtime);
            gate.grant();
            let (next, _) = leaving.pop().expect("every session ended before the Will");
            let sent: Vec<_> = runtime.lifecycle_inflight.values().copied().collect();
            runtime.close(next, "test_close").unwrap();
            // A command is no longer counted in flight once its answer has
            // come, taken or not: the next one is known by its operation.
            until(runtime, |r| {
                let mut commands = r.lifecycle_inflight.values();
                commands.any(|id| !sent.contains(id)) || r.will_page_waits() || publishing(r)
            });
            let ahead = runtime.owner.lifecycle_digest();
            take_answers(runtime);
            until(runtime, |r| {
                r.owner.lifecycle_digest() != ahead || publishing(r)
            });
        }
    });
}

/// The opens in flight hold every permit of the store, their answers not
/// taken yet: a Will that was read waits for one, and gets the first,
/// before the opens that wait.
#[test]
fn a_will_without_a_permit_goes_before_the_opens_that_wait() {
    const PLACES: usize = mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS;
    gated(|runtime, gate| {
        let (dying, _client) = sensor(runtime);
        runtime.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        leave_answers(runtime);
        let mut clients: Vec<_> = (0..2 * PLACES).map(|n| newcomer(runtime, n)).collect();
        until(runtime, |r| {
            r.control_answers() == PLACES && r.lifecycle.len() == PLACES
        });
        gate.close();
        let page = runtime.held_results.pop().expect("a page held");
        runtime.inputs.push_back(page);
        pump(runtime);
        assert!(!publishing(runtime), "there was a permit for the Will");
        take_answers(runtime);
        until(runtime, |r| publishing(r) || r.lifecycle.len() < PLACES);
        assert!(publishing(runtime), "the Will still waits");
        let first = runtime.lifecycle_inflight.values().next().unwrap();
        assert!(
            !runtime.owner.lifecycle_operation_is_live(*first),
            "opens went before it"
        );
        gate.free();
        for client in &mut clients {
            assert_eq!(served_frame(runtime, client).0, 0x20);
        }
    });
}

/// A Will is being published and a subscription waits for it. A session that
/// ends then goes after the subscription: with the store when the Will is
/// published, it would hold the subscription until the next Will is read and
/// goes first, and so on without end.
#[test]
fn a_session_end_does_not_pass_a_subscription_that_waits_for_a_will() {
    gated(|runtime, gate| {
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        let (leaving, _left) = leaver(runtime, "leaving");
        let (dying, _client) = sensor(runtime);
        runtime.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        let page = runtime.held_results.pop().expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, publishing);
        subscribe(runtime, subscriber);
        until(runtime, |r| r.deferred_inputs.len() == 1);
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| !r.lifecycle.is_empty() || in_flight(r) != 0);
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(in_flight(runtime), 0, "the end passed the subscription");
        gate.grant();
        until(runtime, |r| !publishing(r) && !r.inflight.is_empty());
        assert_eq!(in_flight(runtime), 0, "the end passed the subscription");
        gate.free();
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        until(runtime, |r| r.lifecycle.is_empty() && in_flight(r) == 0);
    });
}

/// The end of a client whose session is kept moves no route: a Will read
/// meanwhile does not wait for it.
#[test]
fn an_end_that_keeps_its_session_holds_no_will() {
    gated(|runtime, gate| {
        let (leaving, _left) = leaver(runtime, "leaving");
        let (dying, _client) = sensor(runtime);
        runtime.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let page = runtime.held_results.pop().expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, publishing);
        assert_eq!(in_flight(runtime), 1, "the Will waited for the end");
        gate.free();
        until(runtime, |r| !publishing(r) && in_flight(r) == 0);
    });
}

/// A client that ended waits for its subscription, which waits in the line
/// behind a Will. The Will that leaves the line is progress: the limit of that
/// wait counts from then.
#[test]
fn an_end_behind_a_will_waits_on_when_the_will_leaves() {
    gated(|runtime, gate| {
        let (ending, mut sending) = qos0_order::client(runtime, b"ending", 8);
        let ends = SessionExpiry::OnDisconnect;
        let (leaving, _left) = external_release::connected(runtime, b"leaving", ends);
        let (dying, _client) = sensor(runtime);
        runtime.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        // The Will waits for this end, with the store.
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let page = runtime.held_results.pop().expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, |r| r.will_page_waits());
        subscribe(runtime, ending);
        until(runtime, |r| r.deferred_inputs.len() == 2);
        sending.write_all(&[0xe0, 0]).unwrap();
        until(runtime, |r| {
            ends_take_their_turn::end_wait(r, ending).is_some()
        });
        let before = runtime.progress_at.line;
        gate.grant();
        until(runtime, publishing);
        assert!(runtime.progress_at.line > before, "no progress was noted");
        assert!(ends_take_their_turn::end_wait(runtime, ending).is_some());
        gate.free();
        until(runtime, |r| !r.peers.contains_key(&ending));
    });
}
