//! The messages published at QoS 0 that a session receives are sent in the
//! order they were received, those the store holds for it and the live ones
//! (MQTT-4.6.0-5 of MQTT 5, MQTT-4.6.0-6 of 3.1.1). A client that keeps the
//! last value it reads keeps the newest.
use super::fenced_retained::{
    deadlines_now, delays_end, fence_pending_retained, refuse_pending_retained, step_retained,
};
use super::*;
use mqttiumd_contract::outcome::RejectReason;

#[path = "retained_flow.rs"]
mod retained_flow;

pub(super) const TOPIC: u8 = b't';
/// The later message, at QoS 0: without RETAIN, and with it.
pub(super) const PLAIN: u8 = 0x30;
pub(super) const KEPT: u8 = 0x31;

pub(super) fn both_modes(test: impl Fn(&str, &mut Runtime<'_>, &Path)) {
    both_modes_with(128, test);
}

/// `both_modes` with room for `queued` live messages.
pub(super) fn both_modes_with(queued: u32, test: impl Fn(&str, &mut Runtime<'_>, &Path)) {
    with_runtime(queued, |runtime, directory| {
        test("alone", runtime, directory)
    });
    with_runtime_layout(
        queued,
        TestWriter::Sharded(NonZeroUsize::new(2).unwrap()),
        Hooks::default(),
        |runtime, directory| test("shards", runtime, directory),
    );
}

pub(super) fn client(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    receive_maximum: u16,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 0,
                receive_maximum,
                ..connect_packet(client_id)
            },
        )
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (generation, socket)
}

pub(super) fn publish(
    runtime: &mut Runtime<'_>,
    from: ConnectionGeneration,
    header: u8,
    topic: u8,
    body: u8,
) {
    let bytes = if header & 0x06 == 0 {
        vec![0, 1, topic, 0, body]
    } else {
        vec![0, 1, topic, 0, body, 0, body]
    };
    runtime.packet(from, header, bytes).unwrap();
}

pub(super) fn subscribe(runtime: &mut Runtime<'_>, from: ConnectionGeneration, topic: u8, qos: u8) {
    runtime
        .packet(from, 0x82, vec![0, 1, 0, 0, 1, topic, qos])
        .unwrap();
}

/// Serves the runtime until the store owes it nothing.
pub(super) fn settle(runtime: &mut Runtime<'_>) {
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
}

/// Serves the runtime long enough for a thread of it to read the store.
pub(super) fn quiet(runtime: &mut Runtime<'_>) {
    let until = Instant::now() + Duration::from_millis(200);
    while Instant::now() < until {
        pump(runtime);
    }
}

/// The payloads of the next `count` PUBLISH packets, those at QoS 1
/// acknowledged if `acknowledge`.
pub(super) fn payloads(
    runtime: &mut Runtime<'_>,
    socket: &mut TcpStream,
    count: usize,
    acknowledge: bool,
) -> String {
    let deadline = Instant::now() + PATIENCE;
    let mut read = String::new();
    let mut first = [0u8; 1];
    while read.len() < count && Instant::now() < deadline {
        pump(runtime);
        socket
            .set_read_timeout(Some(Duration::from_millis(2)))
            .unwrap();
        if !matches!(socket.peek(&mut first), Ok(1)) {
            continue;
        }
        socket.set_read_timeout(Some(PATIENCE)).unwrap();
        let (kind, body) = read_frame(socket);
        if kind & 0xf0 == 0x30 {
            read.push(char::from(*body.last().unwrap()));
            if acknowledge && kind & 0x06 != 0 {
                socket.write_all(&[0x40, 2, body[3], body[4]]).unwrap();
            }
        }
    }
    read
}

/// No SUBSCRIBE: two messages of one publisher to one topic, the first
/// with RETAIN, both at QoS 0.
#[test]
fn a_qos0_message_does_not_pass_an_earlier_one_with_retain() {
    let seen = std::cell::RefCell::new(Vec::new());
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        quiet(runtime);
        publish(runtime, publisher, KEPT, TOPIC, b'a');
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        let read = payloads(runtime, &mut subscribed, 2, true);
        seen.borrow_mut().push((mode.to_string(), read));
    });
    let wrong: Vec<_> = seen
        .into_inner()
        .into_iter()
        .filter(|(_, read)| read != "ab")
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Retain As Published decides the RETAIN bit a connected session reads.
#[test]
fn a_retained_qos0_message_keeps_its_retain_bit_when_the_subscription_asks() {
    for as_published in [false, true] {
        both_modes(|mode, runtime, _| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            subscribe(runtime, subscriber, TOPIC, u8::from(as_published) << 3);
            settle(runtime);
            assert_eq!(read_frame(&mut subscribed).0, 0x90);
            publish(runtime, publisher, KEPT, TOPIC, b'a');
            publish(runtime, publisher, PLAIN, TOPIC, b'b');
            settle(runtime);
            let first = read_frame(&mut subscribed);
            let second = read_frame(&mut subscribed);
            let expected = PLAIN | u8::from(as_published);
            assert_eq!((first.0, second.0), (expected, PLAIN), "{mode}");
        });
    }
}

/// `a`, with RETAIN, is fenced: the store never executed it, and it is
/// issued again. A SUBSCRIBE received between the two is answered at once, and
/// the second issue goes to its client.
#[test]
fn a_subscribe_before_the_second_issue_of_a_fenced_retained_message_gets_it() {
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        step_retained(runtime, publisher, &[TOPIC], b"a");
        fence_pending_retained(runtime);
        subscribe(runtime, subscriber, TOPIC, 0);
        assert_eq!(served_frame(runtime, &mut subscribed).0, 0x90, "{mode}");
        delays_end(runtime);
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "a", "{mode}");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "b", "{mode}");
    });
}

/// A client whose Will is `body`, at QoS 0 on the topic.
pub(super) fn client_with_will(
    runtime: &mut Runtime<'_>,
    body: u8,
) -> (ConnectionGeneration, TcpStream) {
    let (dying, mut socket) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        clean_start: true,
        expiry: SessionExpiry::OnDisconnect,
        will: Some(mqttiumd_contract::will::WillSpec {
            retain: false,
            qos: mqttiumd_contract::packet::Qos::AtMostOnce,
            topic: SharedBytes::copy_from(&[TOPIC], 1).unwrap(),
            payload: SharedBytes::copy_from(&[body], 1).unwrap(),
        }),
        ..connect_packet(b"dying")
    };
    runtime.connect(dying, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut socket).0, 0x20);
    (dying, socket)
}

/// A Will at QoS 0 reaches a connected session by the lane, once it is
/// committed: in order with the live messages, and stored for nobody.
#[test]
fn a_qos0_will_reaches_a_connected_session_in_order() {
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
        let (dying, _dying_client) = client_with_will(runtime, b'w');
        publish(runtime, publisher, PLAIN, TOPIC, b'a');
        runtime.close(dying, "test_close").unwrap();
        assert_eq!(payloads(runtime, &mut subscribed, 2, true), "aw", "{mode}");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "b", "{mode}");
    });
}

/// `connection` ends with a DISCONNECT, and its session is absent.
pub(super) fn leave(runtime: &mut Runtime<'_>, connection: ConnectionGeneration) {
    runtime.packet(connection, 0xe0, Vec::new()).unwrap();
    until(runtime, |r| {
        !r.peers.contains_key(&connection) && r.owner.session_for_connection(connection).is_none()
    });
    settle(runtime);
}

/// `subscriber`, subscribed to `u` at QoS 1 and to the topic at QoS 0,
/// comes back to a session that is owed `backlog` messages at QoS 1, read
/// here but not acknowledged, and `a`, stored after them. With a backlog it
/// came back once before, and left without `a`.
pub(super) fn back_to_a_stored_message(
    runtime: &mut Runtime<'_>,
    publisher: ConnectionGeneration,
    backlog: u8,
) -> TcpStream {
    let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
    subscribe(runtime, subscriber, b'u', 1);
    settle(runtime);
    assert_eq!(read_frame(&mut subscribed).0, 0x90);
    subscribe(runtime, subscriber, TOPIC, 0);
    settle(runtime);
    leave(runtime, subscriber);
    for _ in 0..backlog {
        publish(runtime, publisher, 0x32, b'u', b'x');
        settle(runtime);
    }
    publish(runtime, publisher, KEPT, TOPIC, b'a');
    settle(runtime);
    let back = |runtime: &mut Runtime<'_>| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let read = payloads(runtime, &mut subscribed, usize::from(backlog), false);
        assert_eq!(read, "x".repeat(usize::from(backlog)));
        (subscriber, subscribed)
    };
    if backlog > 0 {
        let (subscriber, _subscribed) = back(runtime);
        leave(runtime, subscriber);
    }
    back(runtime).1
}

/// Acknowledges the first `count` messages at QoS 1.
pub(super) fn acknowledge(socket: &mut TcpStream, count: u8) {
    for id in 1..=count {
        socket.write_all(&[0x40, 2, 0, id]).unwrap();
    }
}

/// A session that comes back is owed a stored message; a live one is
/// published as soon as it is connected. No SUBSCRIBE.
#[test]
fn a_qos0_message_does_not_pass_the_one_stored_for_an_absent_session() {
    let mut wrong = Vec::new();
    // Behind a full window, the stored message is not even read yet.
    for backlog in [0u8, 8] {
        let seen = std::cell::RefCell::new(Vec::new());
        both_modes(|mode, runtime, _| {
            let (publisher, _publishing) = client(runtime, b"publisher", 100);
            let mut subscribed = back_to_a_stored_message(runtime, publisher, backlog);
            publish(runtime, publisher, PLAIN, TOPIC, b'b');
            if backlog > 0 {
                quiet(runtime);
            }
            acknowledge(&mut subscribed, backlog);
            let read = payloads(runtime, &mut subscribed, 2, true);
            seen.borrow_mut().push((mode.to_string(), read));
        });
        for (mode, read) in seen.into_inner() {
            if read != "ab" {
                wrong.push(format!("{mode} backlog={backlog}: {read}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// `a`, with RETAIN, is fenced while its receiver is absent. The receiver
/// comes back before the second issue: `b`, live, waits for the answer to
/// it, though a message at QoS 1 is stored and sent meanwhile. Refused, `a`
/// is never sent, and no read follows.
#[test]
fn a_qos0_message_waits_for_the_second_issue_of_a_fenced_one() {
    let seen = std::cell::RefCell::new(Vec::new());
    for expected in ["xab", "xb"] {
        both_modes(|mode, runtime, _| {
            let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
            let (publisher, _publishing) = client(runtime, b"publisher", 8);
            subscribe(runtime, subscriber, TOPIC, 1);
            settle(runtime);
            assert_eq!(read_frame(&mut subscribed).0, 0x90);
            leave(runtime, subscriber);
            step_retained(runtime, publisher, &[TOPIC], b"a");
            fence_pending_retained(runtime);
            let (_, mut subscribed) = client(runtime, b"subscriber", 8);
            publish(runtime, publisher, 0x32, TOPIC, b'x');
            let mut read = payloads(runtime, &mut subscribed, 1, true);
            publish(runtime, publisher, PLAIN, TOPIC, b'b');
            quiet(runtime);
            deadlines_now(runtime);
            if expected == "xb" {
                refuse_pending_retained(runtime, RejectReason::PreconditionFailed);
            }
            read += &payloads(runtime, &mut subscribed, expected.len() - 1, true);
            seen.borrow_mut().push((mode.to_string(), expected, read));
        });
    }
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, expected, read)| read != expected);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Stored and live messages in turn: each waits for those before it.
#[test]
fn stored_and_live_qos0_messages_keep_one_order() {
    let seen = std::cell::RefCell::new(Vec::new());
    both_modes(|mode, runtime, _| {
        let (publisher, _publishing) = client(runtime, b"publisher", 100);
        let mut subscribed = back_to_a_stored_message(runtime, publisher, 8);
        for (header, body) in [(PLAIN, b'b'), (KEPT, b'c'), (PLAIN, b'd'), (KEPT, b'e')] {
            publish(runtime, publisher, header, TOPIC, body);
            // The commit of a stored one is known before the next is received.
            settle(runtime);
        }
        quiet(runtime);
        acknowledge(&mut subscribed, 8);
        let read = payloads(runtime, &mut subscribed, 5, true);
        seen.borrow_mut().push((mode.to_string(), read));
    });
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read)| read != "abcde");
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Serves the runtime until the store answered `count` SUBSCRIBEs, and
/// reads no answer meanwhile: the last one waits.
fn committed(runtime: &mut Runtime<'_>, directory: &Path, count: usize) {
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
    let deadline = Instant::now() + PATIENCE;
    while super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter(|line| line.contains("\"store_result\"") && line.contains("\"Subscriptions\""))
        .count()
        < count
    {
        assert!(Instant::now() < deadline, "the SUBSCRIBE never committed");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A message published right after the SUBSCRIBE committed.
#[test]
fn a_qos0_message_does_not_pass_the_retained_one_of_a_subscribe() {
    let mut wrong = Vec::new();
    for granted in [0u8, 1] {
        for later in [KEPT, PLAIN] {
            let seen = std::cell::RefCell::new(Vec::new());
            both_modes(|mode, runtime, directory| {
                let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
                let (publisher, _publishing) = client(runtime, b"publisher", 8);
                publish(runtime, publisher, KEPT, TOPIC, b'a');
                settle(runtime);
                subscribe(runtime, subscriber, TOPIC, granted);
                committed(runtime, directory, 1);
                // The journal has the commit before the runtime has its answer.
                while !runtime.inflight.is_empty() {
                    runtime.writer_results().unwrap();
                }
                publish(runtime, publisher, later, TOPIC, b'b');
                let read = payloads(runtime, &mut subscribed, 2, true);
                seen.borrow_mut().push((mode.to_string(), read));
            });
            for (mode, read) in seen.into_inner() {
                if read != "ab" {
                    wrong.push(format!(
                        "{mode} granted {granted}, later {later:#x}: {read}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The same while the SUBACK waits for a place in the output of the
/// subscriber.
#[test]
fn a_qos0_message_does_not_pass_the_retained_one_of_a_waiting_suback() {
    both_modes(|mode, runtime, directory| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        publish(runtime, publisher, KEPT, TOPIC, b'a');
        settle(runtime);
        runtime.peers[&subscriber].io.hold_output(true);
        for _ in 0..net::OUTPUT_SLOTS {
            runtime.packet(subscriber, 0xc0, Vec::new()).unwrap();
            runtime.drain_inputs().unwrap();
        }
        subscribe(runtime, subscriber, TOPIC, 0);
        committed(runtime, directory, 1);
        settle(runtime);
        let queued = runtime.peers[&subscriber].io.queued_first_bytes();
        assert!(!queued.contains(&0x90), "{mode}: the SUBACK found a place");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        quiet(runtime);
        runtime.peers[&subscriber].io.hold_output(false);
        let read = payloads(runtime, &mut subscribed, 2, true);
        assert_eq!(read, "ab", "{mode}");
    });
}

/// The same behind a full Receive Maximum: the copy, though sent at QoS 0,
/// is not read before the window opens.
#[test]
fn a_qos0_message_does_not_pass_a_retained_one_behind_a_full_window() {
    let seen = std::cell::RefCell::new(Vec::new());
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 1);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        publish(runtime, publisher, KEPT, TOPIC, b'a');
        subscribe(runtime, subscriber, b'u', 1);
        settle(runtime);
        publish(runtime, publisher, 0x32, b'u', b'x');
        assert_eq!(payloads(runtime, &mut subscribed, 1, false), "x");
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        quiet(runtime);
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        quiet(runtime);
        // The PUBACK of the first message opens the window.
        subscribed.write_all(&[0x40, 2, 0, 1]).unwrap();
        let read = payloads(runtime, &mut subscribed, 2, true);
        seen.borrow_mut().push((mode.to_string(), read));
    });
    let mut wrong = seen.into_inner();
    wrong.retain(|(_, read)| read != "ab");
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The messages being accepted have the room of one, its topic and its payload:
/// each waits until the one before it has left for its reader. The answers of
/// the store and the steps of the owner are enough for that: no PUBACK is seen
/// to be written meanwhile.
#[test]
fn a_message_waits_for_the_room_of_the_one_before_it() {
    PAYLOAD_BYTES.with(|bytes| bytes.set(2));
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        subscribe(runtime, subscriber, TOPIC, 0);
        settle(runtime);
        assert_eq!(read_frame(&mut subscribed).0, 0x90);
        quiet(runtime);
        // As many as the Receive Maximum allows.
        for body in b'a'..=b'h' {
            publish(runtime, publisher, 0x32, TOPIC, body);
        }
        runtime.drain_inputs().unwrap();
        assert!(!runtime.deferred_inputs.is_empty(), "{mode}: one waits");
        let deadline = Instant::now() + PATIENCE;
        while !(runtime.deferred_inputs.is_empty() && runtime.inputs.is_empty()) {
            assert!(Instant::now() < deadline, "{mode}: nobody wakes it");
            runtime.dispatch().unwrap();
            runtime.writer_results().unwrap();
            runtime.drain_inputs().unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        let read = payloads(runtime, &mut subscribed, 8, true);
        assert_eq!(read, "abcdefgh", "{mode}");
    });
    PAYLOAD_BYTES.with(|bytes| bytes.set(4 << 20));
}

/// One client publishes at QoS 1, 0 and 1 on a topic within one commit. The
/// message at QoS 0 waits for the first one, and leaves before the answer to the
/// last one is handled: a reader at QoS 1, which gets those two with their
/// answers (inline claims), has the same order.
#[test]
fn a_message_that_waits_leaves_between_two_answers_of_one_commit() {
    both_modes(|mode, runtime, _| {
        runtime.owner.enable_inline_claims();
        let (publisher, _publishing) = client(runtime, b"publisher", 100);
        let mut readers = [(&b"zero"[..], 0), (b"one", 1)].map(|(id, qos)| {
            let (generation, socket) = client(runtime, id, 8);
            subscribe(runtime, generation, TOPIC, qos);
            settle(runtime);
            socket
        });
        quiet(runtime);
        for (header, body) in [(0x32, b'1'), (PLAIN, b'2'), (0x32, b'3')] {
            publish(runtime, publisher, header, TOPIC, body);
        }
        runtime.drain_inputs().unwrap();
        runtime.dispatch().unwrap();
        // Both answers are there when the runtime looks for them.
        std::thread::sleep(Duration::from_millis(100));
        for (qos, socket) in readers.iter_mut().enumerate() {
            assert_eq!(
                payloads(runtime, socket, 3, true),
                "123",
                "{mode}, QoS {qos}"
            );
        }
    });
}

/// A client publishes a retained message while the retained Will of another one
/// is with the store, on the same topic. The store ends on the message, and so
/// does a reader at QoS 0: it has the Will first, whichever of the two is ready
/// when the answer for the Will comes.
#[test]
fn a_retained_message_does_not_pass_the_will_before_it() {
    both_modes(|mode, runtime, _| {
        let (reader, mut reading) = client(runtime, b"reader", 8);
        subscribe(runtime, reader, TOPIC, 0);
        settle(runtime);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        let (lost, mut client_lost) = peer(runtime);
        let mut connect = will_connect(b"lost", SessionExpiry::OnDisconnect);
        connect.keep_alive = 0;
        let will = connect.will.as_mut().unwrap();
        will.retain = true;
        will.topic = SharedBytes::copy_from(&[TOPIC], 1).unwrap();
        will.payload = SharedBytes::copy_from(b"w", 1).unwrap();
        runtime.connect(lost, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut client_lost).0, 0x20);
        quiet(runtime);
        runtime.close(lost, "test_close").unwrap();
        until(runtime, |r| r.owner.will_status().admission_pending);
        publish(runtime, publisher, KEPT, TOPIC, b'm');
        runtime.drain_inputs().unwrap();
        assert!(runtime.owner.will_status().admission_pending);
        assert_eq!(payloads(runtime, &mut reading, 2, true), "wm", "{mode}");
        settle(runtime);
        let (late, mut late_reading) = client(runtime, b"late", 8);
        subscribe(runtime, late, TOPIC, 0);
        assert_eq!(payloads(runtime, &mut late_reading, 1, true), "m", "{mode}");
    });
}

/// A message stored at QoS 1 closes no lane: the first is not acknowledged,
/// the last waits in the store, behind those one read brings, and a live one
/// at QoS 0 is sent.
#[test]
fn a_message_stored_at_qos1_closes_no_lane() {
    both_modes(|mode, runtime, _| {
        let (subscriber, _subscribed) = client(runtime, b"subscriber", 1);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        for (topic, qos) in [(b'u', 1), (TOPIC, 0)] {
            subscribe(runtime, subscriber, topic, qos);
            settle(runtime);
        }
        leave(runtime, subscriber);
        for body in *b"123456789" {
            publish(runtime, publisher, 0x32, b'u', body);
            settle(runtime);
        }
        let (_, mut subscribed) = client(runtime, b"subscriber", 1);
        assert_eq!(payloads(runtime, &mut subscribed, 1, false), "1", "{mode}");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        assert_eq!(payloads(runtime, &mut subscribed, 1, false), "b", "{mode}");
    });
}
