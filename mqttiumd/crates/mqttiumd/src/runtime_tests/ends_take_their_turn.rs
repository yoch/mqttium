//! An end of a connection waits for what its client sent before it. The end
//! of the client's input waits for all of it, as a DISCONNECT does in its
//! connection; any end waits for what the core has put aside. The wait has a
//! limit, at which what is left is given up and counted
//! (`models/connection-end`).
use super::page_admission::served;
use super::qos0_beside_commands::{
    AT_LEAST_ONCE, DISCONNECT, World, passes, passing, with_held_store,
};
use super::qos0_order::{KEPT, PLAIN, TOPIC, client, payloads, publish, quiet, settle, subscribe};
use super::*;
use mqttiumd_contract::packet::Qos;
use std::net::Shutdown;

fn with_runtimes(test: impl Fn(&mut Runtime<'_>, &Path)) {
    with_runtime(128, &test);
}

/// The details of the close of `generation`, once it is closed.
fn closed(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    generation: ConnectionGeneration,
) -> serde_json::Value {
    until(runtime, |r| !r.peers.contains_key(&generation));
    let events = journal_file_text(directory.join("events.jsonl"));
    events
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| {
            event["kind"] == "connection_closed"
                && event["connection"].as_str() == Some(&generation.get().to_string())
        })
        .expect("its close was recorded")["details"]
        .clone()
}

fn not_taken(qos0: u32, qos1: u32, qos2: u32) -> serde_json::Value {
    serde_json::json!({"qos0": qos0, "qos1": qos1, "qos2": qos2})
}

/// The end of `generation` that waits, if one does.
pub(super) fn end_wait<'r>(
    runtime: &'r Runtime<'_>,
    generation: ConnectionGeneration,
) -> Option<&'r EndWait> {
    let cold = runtime.peers.get(&generation)?.cold.as_deref()?;
    cold.end_wait.as_ref()
}

/// A 3.1.1 client whose Will on `TOPIC` has the payload `w`.
fn with_will(client_id: &[u8]) -> codec::Connect {
    codec::Connect {
        version: codec::Version::V311,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: Qos::AtLeastOnce,
            topic: SharedBytes::copy_from(&[TOPIC], 1024).unwrap(),
            payload: SharedBytes::copy_from(b"w", 1024).unwrap(),
            properties: Default::default(),
        }),
        ..passing(client_id)
    }
}

/// A PUBLISH of a 3.1.1 client on the wire, on `TOPIC`.
fn wire(qos: Qos, id: u16, payload: u8) -> Vec<u8> {
    let [high, low] = id.to_be_bytes();
    match qos {
        Qos::AtMostOnce => vec![0x30, 4, 0, 1, TOPIC, payload],
        _ => vec![0x30 | (qos as u8) << 1, 6, 0, 1, TOPIC, high, low, payload],
    }
}

/// The end of `generation`, which waits, has waited for its whole limit: its
/// next visit gives up what is before it. No test has to beat a short limit.
pub(super) fn at_its_limit(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    // Its limit is the start of the broker: the index of the deadlines, which
    // holds none from before it, moves with it.
    let started = runtime.started;
    let since = started - runtime.peer_deadlines.bounds.credit;
    let peer = runtime.peers.get_mut(&generation).unwrap();
    let wait = peer.cold_mut().end_wait.as_mut();
    wait.expect("its end waits").since = Some(since);
    runtime.progress_at.line = since;
    (runtime.peer_deadlines).forget(generation, peer, started);
    peer.armed = 0;
    (runtime.peer_deadlines).arm(generation, peer, started, runtime.progress_at);
    runtime.pending_peers.insert(generation);
}

/// Sets how long an end waits without progress.
fn limit(runtime: &mut Runtime<'_>, credit: Duration) {
    runtime.limits.settings.bounds.credit = credit;
    runtime.peer_deadlines.bounds.credit = credit;
    let waits = runtime.peers.values_mut();
    for wait in waits.filter_map(|peer| peer.cold.as_deref_mut()?.end_wait.as_mut()) {
        wait.span = credit;
    }
}

fn sorted(text: &str) -> String {
    let mut letters: Vec<char> = text.chars().collect();
    letters.sort_unstable();
    letters.into_iter().collect()
}

/// A reader of `TOPIC` at QoS 0, on a store that answers.
fn reads_all(runtime: &mut Runtime<'_>) -> TcpStream {
    let (reader, mut socket) = client(runtime, b"reader", 20);
    subscribe(runtime, reader, TOPIC, 0);
    assert_eq!(served_frame(runtime, &mut socket).0, 0x90);
    socket
}

/// Applies the answers of the store until the line has nothing of
/// `generation` and none is owed, without a visit of any connection.
fn leaves_the_line(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.deferred_inputs.holds_packets_of(generation) || !runtime.inflight.is_empty() {
        assert!(Instant::now() < deadline, "its packets never left the line");
        runtime.writer_results().unwrap();
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// The messages of the publisher wait in the core for a session command of
/// another client when its connection ends. `end` returns what must live on.
fn put_aside_then(end: impl Fn(&mut World<'_, '_>) -> Option<TcpStream>) {
    with_held_store(|mut world| {
        let publisher = world.publisher.0;
        // Only what leaves the line ends its wait: its limit is far away.
        limit(world.runtime, Duration::from_secs(3600));
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(AT_LEAST_ONCE, b'a');
        world.publishes(KEPT, b'b');
        let _successor = end(&mut world);
        // It waits, and is not visited while the line does not move.
        until(world.runtime, |r| {
            end_wait(r, publisher).is_some()
                && !r.pending_peers.iter().any(|&listed| listed == publisher)
        });
        assert_eq!(world.reads(), "");
        assert!(world.runtime.peers.contains_key(&publisher));
        world.gate.free();
        let read = payloads(world.runtime, &mut world.reader.1, 2, false);
        assert_eq!(sorted(&read), "ab");
        let details = closed(world.runtime, world.directory, publisher);
        assert!(details.get("not_taken").is_none(), "{details}");
    });
}

#[test]
fn a_disconnect_waits_for_what_the_core_put_aside() {
    put_aside_then(|world| {
        world
            .runtime
            .packet(world.publisher.0, DISCONNECT, Vec::new())
            .unwrap();
        None
    });
}

#[test]
fn a_close_of_the_broker_waits_for_what_the_core_put_aside() {
    put_aside_then(|world| {
        world
            .runtime
            .close(world.publisher.0, "test_close")
            .unwrap();
        None
    });
}

#[test]
fn the_end_of_the_input_waits_for_what_the_core_put_aside() {
    put_aside_then(|world| {
        let publisher = world.publisher.0;
        world.publisher.1.shutdown(Shutdown::Write).unwrap();
        until(world.runtime, |r| end_wait(r, publisher).is_some());
        assert!(
            world.runtime.peers[&publisher].closing().is_none(),
            "it is served as if it had stayed"
        );
        None
    });
}

/// The new connection waits too: what the first one sent goes before it.
#[test]
fn a_takeover_waits_for_what_the_core_put_aside() {
    put_aside_then(|world| {
        let (generation, socket) = peer(world.runtime);
        world
            .runtime
            .connect(generation, passing(b"publisher"))
            .unwrap();
        Some(socket)
    });
}

/// 3.1.1 clients send more than their window, then leave.
#[test]
fn everything_sent_before_the_end_of_the_input_is_taken() {
    for disconnects in [true, false] {
        with_runtimes(|runtime, directory| {
            let mut reader = reads_all(runtime);
            let (generation, mut sender) = passes(runtime, with_will(b"sender"));
            let mut sent = Vec::new();
            for id in 1..=50 {
                sent.extend(wire(Qos::AtLeastOnce, id, b'a'));
            }
            if disconnects {
                sent.extend([DISCONNECT, 0]);
            }
            sender.write_all(&sent).unwrap();
            sender.shutdown(Shutdown::Write).unwrap();
            assert_eq!(payloads(runtime, &mut reader, 50, false), "a".repeat(50));
            let details = closed(runtime, directory, generation);
            let code = if disconnects {
                "client_disconnect"
            } else {
                "eof"
            };
            assert_eq!(details["code"], code);
            assert!(details.get("not_taken").is_none(), "{details}");
            if !disconnects {
                assert_eq!(payloads(runtime, &mut reader, 1, false), "w");
            }
            settle(runtime);
            quiet(runtime);
            reader.set_nonblocking(true).unwrap();
            assert!(reader.peek(&mut [0]).is_err(), "nothing more");
        });
    }
}

/// The payloads up to that of the Will, which is the last.
fn up_to_the_will(runtime: &mut Runtime<'_>, reader: &mut TcpStream) -> String {
    let mut read = String::new();
    while !read.contains('w') {
        let next = payloads(runtime, reader, 1, false);
        assert!(!next.is_empty(), "the Will never came: {read}");
        read += &next;
    }
    read
}

/// No PUBREL can come after the end: the message at QoS 2 over the window and
/// the one at QoS 1 behind it have no place, and what needs none is taken.
#[test]
fn a_qos2_message_over_the_window_does_not_hold_the_end() {
    with_runtimes(|runtime, directory| {
        limit(runtime, Duration::from_secs(3600));
        let mut reader = reads_all(runtime);
        let (generation, mut sender) = passes(runtime, with_will(b"sender"));
        let mut sent = Vec::new();
        for id in 1..=LAST {
            sent.extend(wire(Qos::ExactlyOnce, id, b'a'));
        }
        sent.extend(wire(Qos::ExactlyOnce, OVER, b'x'));
        sent.extend(wire(Qos::AtLeastOnce, OVER + 1, b'y'));
        sent.extend(wire(Qos::AtMostOnce, 0, b'z'));
        sender.write_all(&sent).unwrap();
        sender.shutdown(Shutdown::Write).unwrap();
        let details = closed(runtime, directory, generation);
        assert_eq!(details["code"], "eof");
        assert_eq!(details["not_taken"], not_taken(0, 1, 1));
        let read = up_to_the_will(runtime, &mut reader);
        assert!(read.contains('z'), "{read}");
        assert!(!read.contains(['x', 'y']), "{read}");
    });
}

/// A 3.1.1 client with a Will, whose places wait for a PUBREL each and whose
/// next message at QoS 2 waits for one of them.
fn waits_over_the_window(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut sender) = passes(runtime, with_will(b"sender"));
    for id in 1..=LAST {
        sender.write_all(&wire(Qos::ExactlyOnce, id, b'a')).unwrap();
        let answer = (0x50, id.to_be_bytes().to_vec());
        assert_eq!(served_frame(runtime, &mut sender), answer);
    }
    until(runtime, |r| r.frames.is_empty());
    let over = wire(Qos::ExactlyOnce, OVER, b'a');
    sender.write_all(&over).unwrap();
    until(runtime, |r| {
        r.peers[&generation].deferred_publish().is_some()
    });
    (generation, sender)
}

/// Sends `sent`, at most what the transport keeps, and ends the input: the
/// end is known before the next visit.
fn ends_with(runtime: &Runtime<'_>, from: ConnectionGeneration, socket: &TcpStream, sent: &[u8]) {
    let mut socket = socket;
    socket.write_all(sent).unwrap();
    socket.shutdown(Shutdown::Write).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while !runtime.peers[&from].io.input_ended() {
        assert!(Instant::now() < deadline, "set-up: the end was not met");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The PUBREL packets that free its place were received before the end, more
/// packets away than one visit reads: the message that waits is taken.
#[test]
fn a_qos2_message_over_the_window_is_taken_when_a_pubrel_was_received() {
    with_runtimes(|runtime, directory| {
        let mut reader = reads_all(runtime);
        let (generation, sender) = waits_over_the_window(runtime);
        let mut sent = wire(Qos::AtMostOnce, 0, b'z').repeat(20);
        for id in 1..=8 {
            sent.extend([0x62, 2, 0, id]);
        }
        ends_with(runtime, generation, &sender, &sent);
        // So many to visit that each has a small part of the turn.
        let others: Vec<_> = (0..40).map(|_| peer(runtime)).collect();
        for (other, _) in &others {
            runtime.pending_peers.insert(*other);
        }
        runtime.pending_peers.insert(generation);
        runtime.connections().unwrap();
        assert!(
            runtime.peers[&generation].deferred_publish().is_some(),
            "given up before its PUBREL was read"
        );
        let details = closed(runtime, directory, generation);
        assert!(details.get("not_taken").is_none(), "{details}");
        let read = up_to_the_will(runtime, &mut reader);
        assert_eq!(
            sorted(&read),
            [&*"a".repeat(OVER.into()), "w", &"z".repeat(20)].concat()
        );
    });
}

/// Behind the message that waits is more than a connection keeps, where a
/// client that stays is closed: after the end of the input, that message is
/// given up and what needs no place is taken. The same when the connection reads no more already
/// as the end comes.
#[test]
fn a_qos2_message_over_the_window_holds_nothing_when_no_more_can_be_read() {
    const ALL: usize = BEHIND_PACKETS + 8;
    for before in [BEHIND_PACKETS - 12, BEHIND_PACKETS + 1] {
        with_runtimes(|runtime, directory| {
            let mut reader = reads_all(runtime);
            let (generation, mut sender) = waits_over_the_window(runtime);
            // Few of them are for the reader, which is not served meanwhile.
            let some = |count| {
                let nobodys = [0x30, 3, 0, 1, b'n'].repeat(count - 5);
                [nobodys, wire(Qos::AtMostOnce, 0, b'z').repeat(5)].concat()
            };
            sender.write_all(&some(before)).unwrap();
            until(runtime, |r| {
                let peer = &r.peers[&generation];
                let kept = peer
                    .cold
                    .as_deref()
                    .map_or(0, |cold| cold.behind.iter().len());
                kept == before || peer.lookahead_blocked()
            });
            ends_with(runtime, generation, &sender, &some(ALL - before));
            let details = closed(runtime, directory, generation);
            assert_eq!(details["code"], "eof", "{before} before the end");
            assert_eq!(details["not_taken"], not_taken(0, 0, 1));
            let read = up_to_the_will(runtime, &mut reader);
            assert_eq!(
                sorted(&read),
                [&*"a".repeat(LAST.into()), "w", &"z".repeat(10)].concat()
            );
        });
    }
}

/// Messages past the window, more than a connection reads behind the first.
const MORE: u16 = BEHIND_PACKETS as u16 + 8;

/// Connects a client with a Will and holds the store on the command of
/// another; the client then sends its window of messages at QoS 1, `a`, and
/// `over` more, `b`, its DISCONNECT if it `disconnects`, and ends its
/// input.
fn leaves_behind(
    world: &mut World<'_, '_>,
    over: u16,
    disconnects: bool,
) -> (ConnectionGeneration, TcpStream) {
    world.gate.free();
    let (generation, mut sender) = passes(world.runtime, with_will(b"sender"));
    settle(world.runtime);
    world.gate.close();
    world.runtime.close(world.other.0, "test_close").unwrap();
    world.given();
    let mut sent = Vec::new();
    for id in 1..=LAST + over {
        let payload = if id <= LAST { b'a' } else { b'b' };
        sent.extend(wire(Qos::AtLeastOnce, id, payload));
    }
    if disconnects {
        sent.extend([DISCONNECT, 0]);
    }
    sender.write_all(&sent).unwrap();
    sender.shutdown(Shutdown::Write).unwrap();
    (generation, sender)
}

/// Others need the room of a connection whose end waits already: from then on
/// it waits for 5 seconds at most while nothing of its client is taken, where
/// any other end waits for as long as a publication does for a credit. The
/// visit that ends it comes sooner than planned, whichever way the coordinator
/// hears of this need: the end of the input, the end of the transport, or a
/// visit that finds packets before that end.
#[test]
fn an_end_for_room_does_not_wait_for_as_long_as_the_others() {
    type Hears = fn(&mut Runtime<'_>, ConnectionGeneration);
    let input_ends: Hears = |runtime, generation| {
        let peer = runtime.peers.get_mut(&generation).unwrap();
        let wait = peer.cold_mut().end_wait.as_mut().unwrap();
        let mut end = wait.input.take().unwrap();
        end.code = net::ROOM_NEEDED;
        assert!(runtime.end_waits(generation, Some(end)));
    };
    let transport_ends: Hears = |runtime, generation| {
        let code = net::ROOM_NEEDED;
        runtime.close_at_transport_end(generation, code).unwrap();
    };
    let is_visited: Hears = |runtime, generation| {
        runtime.pending_peers.insert(generation);
        runtime.connections().unwrap();
    };
    for (way, hears) in [input_ends, transport_ends, is_visited].iter().enumerate() {
        with_held_store(|mut world| {
            let (generation, _sender) = leaves_behind(&mut world, 4, false);
            let runtime = &mut *world.runtime;
            until(runtime, |r| {
                end_wait(r, generation).is_some_and(|wait| wait.input.is_some())
            });
            // How long after the last progress its next visit is planned.
            let visit = |runtime: &Runtime<'_>| {
                let since = end_wait(runtime, generation).unwrap().since.unwrap();
                let mut entries = runtime.peer_deadlines.entries(runtime.started);
                let entry = entries
                    .find(|(_, of, kind)| *of == generation && *kind == PeerDeadline::CapacityWait);
                entry.expect("a visit is planned").0 - since.max(runtime.progress_at.line)
            };
            assert!(visit(runtime) > Duration::from_secs(59));
            runtime.peers[&generation].io.end_for_its_room();
            hears(runtime, generation);
            assert!(
                visit(runtime) <= Duration::from_secs(5) + Duration::from_nanos(1),
                "way {way}"
            );
        });
    }
}

/// A message of the connection that is taken from the line is its progress
/// (`Ages` in the model): the limit counts from there, also once the line has
/// nothing more of it.
#[test]
fn a_message_taken_from_the_line_is_progress() {
    with_held_store(|mut world| {
        let (generation, _sender) = leaves_behind(&mut world, 4, false);
        until(world.runtime, |r| {
            end_wait(r, generation).is_some_and(|wait| wait.input.is_some())
        });
        // It has waited for longer than the limit, and the line has moved.
        let long_ago = Instant::now().checked_sub(CAPACITY_WAIT * 2);
        let peer = world.runtime.peers.get_mut(&generation).unwrap();
        peer.cold_mut().end_wait.as_mut().unwrap().since = long_ago;
        world.runtime.progress_at.line = Instant::now();
        // The writing of the answers to the first is not reported: the
        // window is still full at the next visit.
        world.runtime.peers[&generation]
            .io
            .pause_wire_progress(true);
        world.gate.free();
        leaves_the_line(world.runtime, generation);
        world.runtime.connections().unwrap();
        let since = end_wait(world.runtime, generation).and_then(|wait| wait.since);
        assert!(since > long_ago, "given up just after a progress");
        world.runtime.peers[&generation]
            .io
            .pause_wire_progress(false);
        let all = usize::from(LAST) + 5;
        let read = payloads(world.runtime, &mut world.reader.1, all, false);
        assert_eq!(read, "a".repeat(LAST.into()) + "bbbbw");
        let details = closed(world.runtime, world.directory, generation);
        assert!(details.get("not_taken").is_none(), "{details}");
    });
}

/// At the limit, what waits in the connection is given up, and so is what
/// is read after it, even if the store answers by then: nothing is taken out
/// of its order. The DISCONNECT behind it is read all the same, and removes
/// the Will.
#[test]
fn nothing_is_taken_after_the_limit() {
    with_held_store(|mut world| {
        limit(world.runtime, Duration::from_millis(300));
        // A window goes to the core; the rest is more than the connection
        // reads behind a publication that waits.
        let (generation, _sender) = leaves_behind(&mut world, MORE, true);
        until(world.runtime, |r| {
            r.peers[&generation]
                .cold
                .as_deref()
                .is_some_and(|cold| cold.not_taken[1] != 0)
        });
        // The store answers before the connection is visited again.
        world.gate.free();
        leaves_the_line(world.runtime, generation);
        let read = payloads(world.runtime, &mut world.reader.1, LAST.into(), false);
        assert_eq!(read, "a".repeat(LAST.into()));
        let details = closed(world.runtime, world.directory, generation);
        assert_eq!(details["code"], "client_disconnect");
        assert_eq!(details["not_taken"], not_taken(0, MORE.into(), 0));
        settle(world.runtime);
        assert_eq!(world.reads(), "");
    });
}

/// The connection has read everything as the limit comes, the DISCONNECT and
/// the end of the input behind the messages that wait: these are given up, and
/// the DISCONNECT is the end, not the end of the input. It removes the Will.
#[test]
fn a_disconnect_behind_what_is_given_up_is_read() {
    with_held_store(|mut world| {
        let (generation, _sender) = leaves_behind(&mut world, 4, true);
        until(world.runtime, |r| {
            end_wait(r, generation).is_some_and(|wait| wait.input.is_some())
        });
        at_its_limit(world.runtime, generation);
        let details = closed(world.runtime, world.directory, generation);
        assert_eq!(details["code"], "client_disconnect");
        assert_eq!(details["not_taken"], not_taken(0, u32::from(LAST) + 4, 0));
        world.gate.free();
        settle(world.runtime);
        assert_eq!(world.reads(), "");
    });
}

/// The coordinator sleeps when a pass did nothing. No answer comes from this
/// store and the connection has no deadline left at its limit: the limit
/// itself asks for the next visit, which reads the DISCONNECT that is still in
/// the transport.
#[test]
fn the_limit_of_an_end_asks_for_the_next_visit() {
    with_held_store(|mut world| {
        let moment = Duration::from_secs(1);
        limit(world.runtime, moment);
        let (generation, _sender) = leaves_behind(&mut world, MORE, true);
        let sent = Instant::now();
        let gives_up = |r: &mut Runtime<'_>| {
            let cold = r.peers[&generation].cold.as_deref();
            cold.is_some_and(|cold| cold.not_taken[1] != 0)
        };
        let (given_up, end) = served(world.runtime, PATIENCE, gives_up);
        assert!(given_up && sent.elapsed() >= moment);
        // What the served loop does between two passes.
        if let Some(until) = end.wait_until() {
            world.runtime.wake.wait_until(until);
        }
        let is_gone = |r: &mut Runtime<'_>| !r.peers.contains_key(&generation);
        assert!(served(world.runtime, PATIENCE, is_gone).0);
        // An answer that never came is given up after 10 s, and would end the
        // wait of a coordinator that sleeps.
        assert!(sent.elapsed() < moment * 5, "{:?}: {end:?}", sent.elapsed());
        assert!(
            end.wait_until().is_none(),
            "it sleeps at the limit: {end:?}"
        );
    });
}

/// Among more than 32 connections a visit reads 16 packets at most. While the
/// line holds the end, the visit that leaves packets in the transport asks for
/// the next one: nothing else is sure to come before the limit of the end.
#[test]
fn what_is_left_to_read_is_read_while_the_line_holds_the_end() {
    with_held_store(|mut world| {
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(AT_LEAST_ONCE, b'a');
        let generation = world.publisher.0;
        until(world.runtime, |r| {
            r.deferred_inputs.holds_packets_of(generation)
        });
        // As after a visit that a packet kept in the connection ended.
        let publisher = world.runtime.peers.get_mut(&generation).unwrap();
        publisher.cold_mut().end_wait = Some(EndWait {
            since: Some(Instant::now()),
            span: CAPACITY_WAIT,
            input: None,
            in_line: true,
            taken: 0,
        });
        let pings = [0xc0, 0].repeat(20);
        ends_with(world.runtime, generation, &world.publisher.1, &pings);
        let others: Vec<_> = (0..32).map(|_| peer(world.runtime)).collect();
        for (other, _) in &others {
            world.runtime.pending_peers.insert(*other);
        }
        world.runtime.pending_peers.insert(generation);
        pump(world.runtime);
        let publisher = &world.runtime.peers[&generation];
        let cold = publisher.cold.as_deref().expect("the line holds the end");
        assert!(cold.may_rest_in_line(), "the line does not hold the end");
        assert!(!cold.holds_packets(), "a packet is kept in the connection");
        assert!(publisher.io.has_pending_incoming(), "one visit read it all");
        let mut listed = world.runtime.pending_peers.iter();
        assert!(
            listed.any(|&listed| listed == generation),
            "nothing asks for the visit that reads the rest"
        );
        until(world.runtime, |r| {
            end_wait(r, generation).is_some_and(|wait| wait.input.is_some())
        });
        assert!(world.runtime.deferred_inputs.holds_packets_of(generation));
    });
}

/// The last packet of an end that waited has left the line, and then the visit
/// that reads the DISCONNECT closes the connection, whose transport ends later.
/// No packet leaves the line any more: only the list of the visits brings the
/// connection to its end, and its client to its next session.
#[test]
fn a_close_that_nothing_in_the_line_holds_is_visited_until_it_is_over() {
    with_held_store(|mut world| {
        limit(world.runtime, Duration::from_secs(3600));
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(AT_LEAST_ONCE, b'a');
        let generation = world.publisher.0;
        until(world.runtime, |r| {
            r.deferred_inputs.holds_packets_of(generation)
        });
        // As after a visit that a packet kept in the connection ended.
        let publisher = world.runtime.peers.get_mut(&generation).unwrap();
        publisher.live_given = true;
        publisher.cold_mut().end_wait = Some(EndWait {
            since: Some(Instant::now()),
            span: Duration::from_secs(3600),
            input: None,
            in_line: true,
            taken: 0,
        });
        world.gate.free();
        leaves_the_line(world.runtime, generation);
        let publisher = &world.runtime.peers[&generation];
        let (reached, release) = publisher.io.wire_pause().hold_finish();
        // Decoded before the next visit, which reads it.
        world.publisher.1.write_all(&[DISCONNECT, 0]).unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !world.runtime.peers[&generation].io.has_pending_incoming() {
            assert!(Instant::now() < deadline, "set-up: nothing was decoded");
            thread::sleep(Duration::from_millis(1));
        }
        until(world.runtime, |r| r.peers[&generation].closing().is_some());
        let mut listed = world.runtime.pending_peers.iter();
        assert!(
            listed.any(|&listed| listed == generation),
            "nothing asks for the visit that ends it"
        );
        reached.recv_timeout(PATIENCE).unwrap();
        pump(world.runtime);
        release.send(()).unwrap();
        closed(world.runtime, world.directory, generation);
    });
}

/// A SUBSCRIBE of nine filters is served in parts. It is given up when the
/// core has the first part: the answer to that one is no answer to the whole.
#[test]
fn a_subscribe_given_up_in_part_has_no_answer() {
    with_held_store(|mut world| {
        limit(world.runtime, Duration::from_millis(300));
        let (publisher, socket) = (world.publisher.0, &mut world.publisher.1);
        world.runtime.close(world.other.0, "test_close").unwrap();
        until(world.runtime, |r| !r.lifecycle_inflight.is_empty());
        let mut body = vec![0, 1, 0];
        for filter in b'0'..=b'8' {
            body.extend([0, 1, filter, 0]);
        }
        let mut sent = vec![0x82, body.len() as u8];
        sent.extend(body);
        socket.write_all(&sent).unwrap();
        socket.shutdown(Shutdown::Write).unwrap();
        until(world.runtime, |r| {
            end_wait(r, publisher).is_some_and(|wait| wait.since.is_none())
        });
        assert!(
            world.runtime.deferred_inputs.holds_packets_of(publisher),
            "set-up: the core has a part"
        );
        // The store answers before the connection is visited again.
        world.gate.free();
        leaves_the_line(world.runtime, publisher);
        settle(world.runtime);
        closed(world.runtime, world.directory, publisher);
        let mut answered = Vec::new();
        socket.read_to_end(&mut answered).unwrap();
        assert!(answered.is_empty(), "{answered:02x?}");
    });
}

/// The head of the line waits for something that never comes back, and its
/// connection has ended: it leaves the line at its limit, and the message of
/// the other client behind it goes. A third connection, which gives up from
/// behind the head, does not move the limit of the others.
#[test]
fn the_line_goes_on_past_the_end_of_a_connection_that_never_gets_its_exchange() {
    with_held_store(|mut world| {
        world.gate.free();
        let third = passes(world.runtime, passing(b"third"));
        let last = passes(world.runtime, passing(b"last"));
        settle(world.runtime);
        world.gate.close();
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(AT_LEAST_ONCE, b'a');
        publish(world.runtime, third.0, AT_LEAST_ONCE, TOPIC, b'b');
        publish(world.runtime, last.0, AT_LEAST_ONCE, TOPIC, b'c');
        world.runtime.drain_inputs().unwrap();
        assert_eq!(world.runtime.deferred_inputs.len(), 3);
        let stuck = world.publisher.0;
        world.runtime.test_controls.force_packet_capacity = Some((stuck, Resource::ResultSlots));
        world.runtime.close(stuck, "test_close").unwrap();
        world.runtime.close(third.0, "test_close").unwrap();
        world.gate.free();
        settle(world.runtime);
        assert_eq!(world.reads(), "", "the head never gets what it waits for");

        let moved = world.runtime.progress_at.line;
        let over = |runtime: &mut Runtime<'_>, generation| {
            at_its_limit(runtime, generation);
            until(runtime, |r| !r.peers.contains_key(&generation));
        };
        over(world.runtime, third.0);
        assert!(
            world.runtime.progress_at.line < moved,
            "a packet that leaves from behind the head is no progress"
        );
        assert!(world.runtime.peers.contains_key(&stuck));
        over(world.runtime, stuck);
        assert!(world.runtime.progress_at.line >= moved);
        for generation in [stuck, third.0] {
            let details = closed(world.runtime, world.directory, generation);
            assert_eq!(details["not_taken"], not_taken(0, 1, 0));
        }
        let read = payloads(world.runtime, &mut world.reader.1, 1, false);
        assert_eq!(read, "c");
    });
}

/// The limit is reached by itself, by the index of the deadlines, and the
/// connection leaves the table with nothing else to wake it.
#[test]
fn an_end_that_waits_goes_at_its_limit() {
    with_held_store(|mut world| {
        world.runtime.close(world.other.0, "test_close").unwrap();
        world.given();
        world.publishes(AT_LEAST_ONCE, b'a');
        let moment = Duration::from_millis(300);
        limit(world.runtime, moment);
        let ended = Instant::now();
        world
            .runtime
            .packet(world.publisher.0, DISCONNECT, Vec::new())
            .unwrap();
        let details = closed(world.runtime, world.directory, world.publisher.0);
        assert!(ended.elapsed() >= moment);
        assert_eq!(details["code"], "client_disconnect");
        assert_eq!(details["not_taken"], not_taken(0, 1, 0));
    });
}

/// Once the close is decided its flush has a limit of its own; the end waits
/// again when the connection retires.
#[test]
fn the_limit_of_an_end_does_not_count_during_the_closing_flush() {
    with_runtime(128, |runtime, _| {
        let (generation, _client) = connected(runtime, b"flushing");
        let owed = |r: &Runtime<'_>| {
            let bounds = &r.limits.settings.bounds;
            let kind = PeerDeadline::CapacityWait;
            super::super::peer_deadlines::deadline_of(
                &r.peers[&generation],
                kind,
                r.started,
                r.progress_at,
                bounds,
            )
        };
        let now = Instant::now();
        let cold = |r: &mut Runtime<'_>, change: fn(&mut PeerCold, Instant)| {
            change(r.peers.get_mut(&generation).unwrap().cold_mut(), now);
        };
        cold(runtime, |cold, now| {
            cold.end_wait = Some(EndWait {
                since: Some(now),
                span: CAPACITY_WAIT,
                input: None,
                in_line: true,
                taken: 0,
            });
        });
        assert!(owed(runtime).is_some());
        cold(runtime, |cold, now| {
            let facts = CloseFacts {
                code: "test_close",
                decided: now,
                observed_at: 0,
                expiry: None,
                will: None,
            };
            cold.decide_close(false, || Ok(facts)).unwrap();
        });
        assert_eq!(owed(runtime), None);
        cold(runtime, |cold, _| cold.retire());
        assert!(owed(runtime).is_some());
    });
}

/// A client with a Will that reads nothing more: the answer to its PINGREQ
/// found no room in its output, which never has any again. The channel and
/// the output it replaces live as long as the connection.
fn reads_nothing(
    runtime: &mut Runtime<'_>,
) -> (ConnectionGeneration, TcpStream, impl Sized + use<>) {
    let (generation, mut sender) = passes(runtime, with_will(b"sender"));
    let output = blocks_output(runtime, generation, &mut sender);
    (generation, sender, output)
}

/// What `reads_nothing` does to the client `sender` on `generation`.
fn blocks_output(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    sender: &mut TcpStream,
) -> impl Sized + use<> {
    let (full, queued) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
    for _ in 0..net::OUTPUT_SLOTS {
        full.try_send(net::Write {
            expiry: None,
            correlation: None,
            bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
            payload: None,
            report: net::WriteReport::Complete,
            live: None,
        })
        .unwrap();
    }
    let output = std::mem::replace(
        &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
        full.into(),
    );
    sender.write_all(&[0xc0, 0]).unwrap();
    until(runtime, |r| r.peers[&generation].blocked_output().is_some());
    (queued, output)
}

/// A session that stays, whose connection ends and waits: it counts as absent.
/// What is published for it at QoS 1, or with RETAIN, is stored, and the next
/// connection gets it before what is live. The one that ends takes none of it.
#[test]
fn a_message_sent_while_the_end_waits_is_kept() {
    with_runtimes(|runtime, _| {
        limit(runtime, Duration::from_secs(3600));
        let mut other = reads_all(runtime);
        let (publisher, _publishing) = client(runtime, b"publisher", 100);
        let (generation, mut reader) = client(runtime, b"stays", 8);
        subscribe(runtime, generation, TOPIC, 0);
        assert_eq!(served_frame(runtime, &mut reader).0, 0x90);
        let _output = blocks_output(runtime, generation, &mut reader);
        // Its PUBACK has no room: the end waits.
        let message = [0x32, 7, 0, 1, b'u', 0, 1, 0, b'q'];
        ends_with(runtime, generation, &reader, &message);
        until(runtime, |r| end_wait(r, generation).is_some());
        for (header, body) in [(0x32, b'a'), (PLAIN, b'x'), (KEPT, b'b')] {
            publish(runtime, publisher, header, TOPIC, body);
            settle(runtime);
            quiet(runtime);
        }
        assert_eq!(payloads(runtime, &mut other, 3, false), "axb");
        assert!(end_wait(runtime, generation).is_some(), "it waits still");
        limit(runtime, CAPACITY_WAIT);
        at_its_limit(runtime, generation);
        until(runtime, |r| !r.peers.contains_key(&generation));
        settle(runtime);
        let (_, mut back) = client(runtime, b"stays", 8);
        publish(runtime, publisher, PLAIN, TOPIC, b'c');
        assert_eq!(payloads(runtime, &mut back, 3, false), "abc");
    });
}

/// A client of the session `stays`, over TLS if `tls`.
fn stays(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    tls: bool,
) -> (ConnectionGeneration, TcpStream) {
    if !tls {
        return client(runtime, b"stays", 8);
    }
    let (generation, mut secured) = tls_test_peer(runtime, directory);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(b"stays")
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut secured).0, 0x20);
    (generation, secured.into_parts().1)
}

/// The transport of `generation` fails, which the runtime has not read yet.
fn resets(runtime: &Runtime<'_>, generation: ConnectionGeneration, socket: TcpStream) {
    socket2::SockRef::from(&socket)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(socket);
    let deadline = Instant::now() + PATIENCE;
    while !runtime.peers[&generation].io.is_finished() {
        assert!(Instant::now() < deadline, "set-up: no failure");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The next connection of `stays` gets `a`, which was kept, then `b`.
fn has_kept(runtime: &mut Runtime<'_>, publisher: ConnectionGeneration) {
    settle(runtime);
    let (_, mut back) = client(runtime, b"stays", 8);
    publish(runtime, publisher, PLAIN, TOPIC, b'b');
    assert_eq!(payloads(runtime, &mut back, 2, false), "ab");
}

/// A session that stays, whose transport failed, or whose client ended its side
/// while the broker can still write to it. What was queued before that end is
/// read is taken after, and kept.
#[test]
fn a_message_queued_when_a_connection_ends_is_kept() {
    for (tls, fails) in [(false, true), (true, true), (false, false)] {
        with_runtimes(|runtime, directory| {
            println!("tls {tls}, the transport fails {fails}");
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let (generation, reader) = stays(runtime, directory, tls);
            subscribe(runtime, generation, TOPIC, 0);
            settle(runtime);
            quiet(runtime);
            let _reader = if fails {
                resets(runtime, generation, reader);
                None
            } else {
                ends_with(runtime, generation, &reader, &[]);
                Some(reader)
            };
            publish(runtime, publisher, 0x32, TOPIC, b'a');
            runtime.connections().unwrap();
            until(runtime, |r| !r.peers.contains_key(&generation));
            has_kept(runtime, publisher);
        });
    }
}

/// Over TLS a connection whose write failed is closed with the end of its
/// input, which may come later. What is published in between is kept. So it is if
/// the write fails before the core knows the connection: the session opens all
/// the same, for a client that no longer reads.
#[test]
fn a_message_sent_after_a_failed_write_is_kept() {
    for known in [true, false] {
        with_runtimes(|runtime, directory| {
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let (first, before) = stays(runtime, directory, false);
            subscribe(runtime, first, TOPIC, 0);
            settle(runtime);
            quiet(runtime);
            resets(runtime, first, before);
            until(runtime, |r| !r.peers.contains_key(&first));
            settle(runtime);
            let (generation, reader) = tls_test_peer(runtime, directory);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(b"stays")
            };
            runtime.connect(generation, connect).unwrap();
            let settings = (!known).then(|| late_settings::taken(runtime));
            until(runtime, |r| match r.will_connects.get(generation) {
                Some(waiting) => waiting.step() == Step::Settings,
                None => r.session_requests.is_empty(),
            });
            quiet(runtime);
            runtime.peers[&generation]
                .io
                .publish_written_for_test(net::Written::Failed {
                    correlation: None,
                    code: "write_io",
                });
            runtime.connections().unwrap();
            assert!(runtime.peers[&generation].io.is_leaving(), "set-up");
            if let Some(settings) = settings {
                runtime.queue(settings).unwrap();
            }
            until(runtime, |r| r.session_requests.is_empty());
            let session = runtime.owner.session_for_connection(generation);
            assert!(session.is_some(), "known {known}: no session");
            settle(runtime);
            quiet(runtime);
            publish(runtime, publisher, 0x32, TOPIC, b'a');
            settle(runtime);
            assert!(runtime.peers.contains_key(&generation), "closed too soon");
            resets(runtime, generation, reader.into_parts().1);
            until(runtime, |r| !r.peers.contains_key(&generation));
            has_kept(runtime, publisher);
        });
    }
}

/// The broker closes the connection of a session that stays, at a deadline or
/// for a take-over, and finds a packet of the client
/// that it had not read, which is refused. The refusal is written at once, and
/// the close goes on at the next visit. What is published in between is kept.
#[test]
fn a_message_sent_once_an_unread_packet_was_refused_is_kept() {
    for way in ["deadline", "take-over"] {
        with_runtimes(|runtime, directory| {
            println!("{way}");
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let (generation, _reader) = stays(runtime, directory, false);
            subscribe(runtime, generation, TOPIC, 0);
            settle(runtime);
            quiet(runtime);
            // A SUBSCRIBE without a filter, read by nobody: it waits for room.
            let unread = (0x82, vec![0, 1, 0].into(), runtime.clock.now());
            let waiting = runtime.peers.get_mut(&generation).unwrap();
            waiting.cold_mut().held_packet = Some(unread);
            let mut next = None;
            match way {
                "deadline" => runtime.close_decided(generation, "keep_alive"),
                _ => {
                    let (after, socket) = peer(runtime);
                    next = Some((after, socket));
                    let connect = codec::Connect {
                        keep_alive: 0,
                        ..connect_packet(b"stays")
                    };
                    runtime.connect(after, connect)
                }
            }
            .unwrap();
            let cold = runtime.peers[&generation].cold.as_deref();
            let facts = cold
                .and_then(|cold| cold.closing())
                .expect("set-up: refused");
            assert!(
                cold.is_some_and(|cold| cold.flush_target().is_some()),
                "{}: its close is not whole in the step that decides it",
                facts.code
            );
            publish(runtime, publisher, 0x32, TOPIC, b'a');
            runtime.drain_inputs().unwrap();
            until(runtime, |r| !r.peers.contains_key(&generation));
            settle(runtime);
            let mut back = if let Some((after, socket)) = next {
                until(runtime, |r| {
                    r.session_requests.is_empty() && r.owner.session_for_connection(after).is_some()
                });
                socket
            } else {
                client(runtime, b"stays", 8).1
            };
            publish(runtime, publisher, PLAIN, TOPIC, b'b');
            assert_eq!(payloads(runtime, &mut back, 2, false), "ab");
        });
    }
}

/// A SUBSCRIBE with more retained messages than one page has, and maybe an
/// UNSUBSCRIBE behind it: what is left to copy when the connection ends does not
/// hold the end. The next connection gets the rest.
#[test]
fn retained_messages_still_to_copy_do_not_hold_the_end() {
    for unsubscribes in [true, false] {
        with_runtimes(|runtime, directory| {
            limit(runtime, Duration::from_secs(3600));
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            for topic in b'0'..=b'~' {
                publish(runtime, publisher, KEPT, topic, b'r');
                settle(runtime);
            }
            let (generation, reader) = client(runtime, b"stays", 8);
            let mut sent = vec![0x82, 7, 0, 1, 0, 0, 1, b'#', 0];
            if unsubscribes {
                sent.extend([0xa2, 6, 0, 2, 0, 0, 1, b'#']);
            }
            ends_with(runtime, generation, &reader, &sent);
            let details = closed(runtime, directory, generation);
            assert_eq!(details["code"], "eof");
            assert!(details.get("not_taken").is_none(), "{details}");
            settle(runtime);
            let (_, mut back) = client(runtime, b"stays", 8);
            if !unsubscribes {
                publish(runtime, publisher, PLAIN, TOPIC, b'z');
                let mut read = String::new();
                while !read.ends_with('z') {
                    let next = payloads(runtime, &mut back, 1, false);
                    assert_eq!(next.len(), 1, "after {read}");
                    read += &next;
                }
                assert!(read.len() > 1, "nothing is left of the replay");
            }
        });
    }
}

/// The end of the input, or a DISCONNECT, is next: it does not wait for the
/// output.
#[test]
fn an_end_with_nothing_before_it_does_not_wait_for_a_blocked_output() {
    for (sent, code) in [(&[][..], "eof"), (&[DISCONNECT, 0], "client_disconnect")] {
        with_runtimes(|runtime, directory| {
            limit(runtime, Duration::from_secs(3600));
            let mut reader = reads_all(runtime);
            let (generation, sender, _output) = reads_nothing(runtime);
            ends_with(runtime, generation, &sender, sent);
            let details = closed(runtime, directory, generation);
            assert_eq!(details["code"], code);
            assert!(details.get("not_taken").is_none(), "{details}");
            if code == "eof" {
                assert_eq!(payloads(runtime, &mut reader, 1, false), "w");
            }
            settle(runtime);
            quiet(runtime);
            reader.set_nonblocking(true).unwrap();
            assert!(reader.peek(&mut [0]).is_err(), "nothing more");
        });
    }
}

/// What came before the end waits for the output as if the client had
/// stayed, up to the limit. What asks for no new work, a PINGREQ or a PUBREL,
/// is taken then and does not wait for the output either; the DISCONNECT
/// behind it is read, and removes the Will.
#[test]
fn a_blocked_output_holds_the_end_up_to_its_limit() {
    for rest in [&[0xc0, 0][..], &[0x62, 2, 0, 9]] {
        with_runtimes(|runtime, directory| {
            let reader = reads_all(runtime);
            let (generation, sender, _output) = reads_nothing(runtime);
            let mut sent = wire(Qos::AtLeastOnce, 1, b'a');
            sent.extend(wire(Qos::AtMostOnce, 0, b'b'));
            sent.extend(rest);
            sent.extend([DISCONNECT, 0]);
            ends_with(runtime, generation, &sender, &sent);
            until(runtime, |r| end_wait(r, generation).is_some());
            assert!(runtime.peers[&generation].closing().is_none());
            at_its_limit(runtime, generation);
            let details = closed(runtime, directory, generation);
            assert_eq!(details["code"], "client_disconnect");
            assert_eq!(details["not_taken"], not_taken(1, 1, 0));
            settle(runtime);
            quiet(runtime);
            reader.set_nonblocking(true).unwrap();
            assert!(reader.peek(&mut [0]).is_err(), "no message and no Will");
        });
    }
}

/// A client whose end waits does not read what it is sent: its transport ends
/// first, at the limit of a write or for the room that others need. What the
/// core has put aside is taken, the rest is given up, and the reason of the
/// close stays the end of the input, which came first.
#[test]
fn a_transport_that_fails_while_the_end_waits_does_not_change_the_reason() {
    for failure in ["write_timeout", "write_room_needed"] {
        with_held_store(|mut world| {
            let (generation, _sender) = leaves_behind(&mut world, 4, false);
            until(world.runtime, |r| {
                end_wait(r, generation).is_some_and(|wait| wait.input.is_some())
            });
            let io = &world.runtime.peers[&generation].io;
            if failure == "write_room_needed" {
                // The limit of a write is never reached.
                io.set_write_clock(&[Instant::now()]);
            }
            // More than the socket buffers of both ends take.
            for _ in 0..16 {
                io.try_send_outgoing(net::Write {
                    expiry: None,
                    correlation: None,
                    bytes: net::FrameBytes::from(vec![0x30; 1 << 20]),
                    payload: None,
                    report: net::WriteReport::None,
                    live: None,
                })
                .unwrap();
            }
            if failure == "write_room_needed" {
                io.end_for_room(io.output_progress().queued, u64::MAX);
            }
            until(world.runtime, |r| {
                r.peers[&generation].retire_code().is_some()
            });
            let peer = &world.runtime.peers[&generation];
            assert_eq!(peer.io.terminal_reason(), Some(failure));
            assert_eq!(peer.retire_code(), Some("eof"));
            world.gate.free();
            let details = closed(world.runtime, world.directory, generation);
            assert_eq!(details["code"], "eof");
            assert_eq!(details["not_taken"], not_taken(0, 4, 0));
            let read = payloads(world.runtime, &mut world.reader.1, OVER.into(), false);
            assert_eq!(read, "a".repeat(LAST.into()) + "w");
        });
    }
}
