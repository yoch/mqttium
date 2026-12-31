//! A Will among clients that come and go without pause, on the real writer.
//! Its read starts beside their session commands; once read, it waits for
//! those with the store that change the routes, and holds the others that do:
//! it leaves whatever the flow. A subscription goes behind it at once.
use super::will_beside_session_ends::receiver;
use super::*;

const TOPIC: &[u8] = b"atelier/sensor/status";

/// `test` on a durable store whose writer answers at the turns of the gate.
pub(super) fn gated(test: impl FnOnce(&mut Runtime<'_>, &TurnGate)) {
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
pub(super) fn newcomer(runtime: &mut Runtime<'_>, n: usize) -> TcpStream {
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

pub(super) fn subscribe(runtime: &mut Runtime<'_>, client: ConnectionGeneration) {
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
pub(super) fn leave_answers(runtime: &mut Runtime<'_>) {
    runtime.test_controls.force_result_slots =
        Some(|input| matches!(input, Input::StoreResult { .. }));
}

pub(super) fn take_answers(runtime: &mut Runtime<'_>) {
    runtime.test_controls.force_result_slots = None;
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
                commands.any(|id| !sent.contains(id))
                    || r.deferred_inputs.holds_will_page()
                    || publishing(r)
            });
            let ahead = runtime.owner.lifecycle_digest();
            take_answers(runtime);
            until(runtime, |r| {
                r.owner.lifecycle_digest() != ahead || publishing(r)
            });
        }
    });
}

/// A session that ends takes its subscriptions with it: a Will that was read
/// waits for the answer, and those that end meanwhile go after it.
#[test]
fn a_page_is_not_passed_by_the_ends_of_sessions_with_subscriptions() {
    gated(|runtime, gate| {
        let (leaving, _left) = receiver(runtime, b"leaving");
        let (next, _next) = receiver(runtime, b"next");
        let (dying, _client) = sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let ahead = *runtime.lifecycle_inflight.values().next().expect("its end");
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, |r| r.deferred_inputs.holds_will_page());
        runtime.close(next, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.len() == 1);
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(in_flight(runtime), 1, "a session command joined it");
        gate.grant();
        let passed = |r: &Runtime<'_>| {
            r.lifecycle_inflight
                .values()
                .any(|command| *command != ahead)
        };
        until(runtime, |r| publishing(r) || passed(r));
        assert!(!passed(runtime), "a session command passed the Will");
        gate.free();
        until(runtime, |r| in_flight(r) == 0 && r.lifecycle.is_empty());
    });
}

/// A Will is with the store: the end of a session that would take a receiver
/// of it away goes after its answer.
#[test]
fn a_session_command_waits_for_the_wills_before_it() {
    gated(|runtime, gate| {
        let (leaving, _left) = receiver(runtime, b"leaving");
        let (dying, _client) = sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, publishing);
        runtime.close(leaving, "test_close").unwrap();
        // Its command is planned, and stays in the box.
        until(runtime, |r| r.owner.lifecycle_count() == 1);
        for _ in 0..3 {
            pump(runtime);
        }
        assert_eq!(in_flight(runtime), 0, "the end passed the Will");
        gate.free();
        until(runtime, |r| {
            !publishing(r) && r.owner.lifecycle_count() == 0
        });
    });
}

/// A subscription goes behind the Will that is with the store, by the same
/// lane: it does not wait for the answer.
#[test]
fn a_subscription_goes_behind_a_will_at_once() {
    gated(|runtime, gate| {
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        let (dying, _client) = sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, publishing);
        subscribe(runtime, subscriber);
        until(runtime, |r| r.inflight.len() == 2);
        assert!(publishing(runtime));
        gate.free();
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        assert!(runtime.owner.will_retry().is_none(), "the Will was refused");
    });
}

/// Clients with subscriptions end without pause, each before the answer to the
/// one ahead. The subscription that waits for the first one goes before the
/// next: they do not pass it one after the other.
#[test]
fn a_subscription_is_not_passed_by_session_commands_without_end() {
    gated(|runtime, gate| {
        let (subscriber, mut receiving) = qos0_order::client(runtime, b"dashboard", 8);
        let (first, _first) = receiver(runtime, b"first");
        let (next, _next) = receiver(runtime, b"next");
        gate.close();
        runtime.close(first, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let ahead = *runtime.lifecycle_inflight.values().next().expect("its end");
        subscribe(runtime, subscriber);
        until(runtime, |r| r.deferred_inputs.len() == 1);
        runtime.close(next, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.len() == 1);
        gate.grant();
        let passed = |r: &Runtime<'_>| r.lifecycle_inflight.values().any(|id| *id != ahead);
        until(runtime, |r| !r.inflight.is_empty() || passed(r));
        assert!(!passed(runtime), "the next end passed the subscription");
        gate.free();
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        until(runtime, |r| in_flight(r) == 0 && r.lifecycle.is_empty());
    });
}

/// The end of a client waits in the queue of the session commands when the
/// read of a Will has its turn: it is handed over first, since the page that
/// the read brings holds those that are not.
#[test]
fn a_session_command_is_handed_over_before_the_read_of_a_will() {
    gated(|runtime, gate| {
        let (dashboard, _receiving) =
            connected_version(runtime, b"dashboard", codec::Version::V311);
        let (first, _first) = receiver(runtime, b"first");
        let (next, _next) = receiver(runtime, b"next");
        let (dying, _client) = sensor(runtime);
        runtime.owner.set_will_gated(true);
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            r.closing_facts() == 0
                && r.lifecycle_inflight.is_empty()
                && r.owner.will_discovery_owed()
        });
        gate.close();
        runtime.close(first, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        // It waits, and will be refused: it needs no command.
        let refused = will_behind_subscription::refused_subscribe();
        runtime.packet(dashboard, 0x82, refused).unwrap();
        until(runtime, |r| r.deferred_inputs.len() == 1);
        // The last pass over the Wills is long over.
        runtime.last_will_scan -= Duration::from_secs(1);
        runtime.owner.set_will_gated(false);
        until(runtime, |r| r.deferred_inputs.len() == 2);
        runtime.close(next, "test_close").unwrap();
        until(runtime, |r| r.lifecycle.len() == 1);
        runtime.test_controls.selection_trace = Some(Vec::new());
        gate.free();
        until(runtime, |r| r.owner.will_status().reading);
        let trace = runtime
            .test_controls
            .selection_trace
            .take()
            .unwrap_or_default();
        let applied = |what: &str| {
            (trace.iter()).position(|line| line.contains(what) && line.contains("Applied"))
        };
        let read = applied("DiscoverWills").expect("the read");
        let end = applied("EndSession");
        assert!(end.is_some_and(|end| end < read), "{trace:#?}");
        until(runtime, |r| {
            in_flight(r) == 0 && !r.owner.will_discovery_owed() && !publishing(r)
        });
    });
}

/// The end of a client whose session is kept moves no route: a Will read
/// meanwhile does not wait for it.
#[test]
fn an_end_that_keeps_its_session_holds_no_will() {
    gated(|runtime, gate| {
        let (leaving, _left) = leaver(runtime, "leaving");
        let (dying, _client) = sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, publishing);
        assert_eq!(in_flight(runtime), 1, "the Will waited for the end");
        gate.free();
        until(runtime, |r| !publishing(r) && in_flight(r) == 0);
    });
}

/// A client that ended waits for its subscription, which waits in the line
/// behind a Will. The Will leaves the line, and that is progress: the limit of
/// that wait would count from then. The subscription leaves it with the Will.
#[test]
fn an_end_behind_a_will_goes_on_when_the_will_leaves() {
    gated(|runtime, gate| {
        let (ending, mut sending) = qos0_order::client(runtime, b"ending", 8);
        let (leaving, _left) = receiver(runtime, b"leaving");
        let (dying, _client) = sensor(runtime);
        runtime.test_controls.hold_will_page = true;
        runtime.close(dying, "test_close").unwrap();
        until(runtime, |r| {
            !r.test_controls.held_results.is_empty() && r.lifecycle_inflight.is_empty()
        });
        gate.close();
        // The Will waits for this end, with the store.
        runtime.close(leaving, "test_close").unwrap();
        until(runtime, |r| in_flight(r) == 1);
        let page = runtime
            .test_controls
            .held_results
            .pop()
            .expect("a page held");
        runtime.inputs.push_back(page);
        until(runtime, |r| r.deferred_inputs.holds_will_page());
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
        until(runtime, |r| r.inflight.len() == 2);
        gate.free();
        until(runtime, |r| !r.peers.contains_key(&ending));
    });
}
