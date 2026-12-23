//! The messages published at QoS 0 that a session receives are sent in the
//! order they were received, those the store holds for it and the live ones
//! (MQTT-4.6.0-5 of MQTT 5, MQTT-4.6.0-6 of 3.1.1). A client that keeps the
//! last value it reads keeps the newest.
use super::fenced_retained::{deadlines_now, fence_pending_retained, step_retained};
use super::*;

const TOPIC: u8 = b't';
/// The later message, at QoS 0: without RETAIN, and with it.
const PLAIN: u8 = 0x30;
const KEPT: u8 = 0x31;

fn both_modes(test: impl Fn(&str, &mut Runtime<'_>, &Path)) {
    with_runtime(128, |runtime, directory| test("alone", runtime, directory));
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(2).unwrap()),
        Hooks::default(),
        |runtime, directory| test("shards", runtime, directory),
    );
}

fn client(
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

fn publish(runtime: &mut Runtime<'_>, from: ConnectionGeneration, header: u8, topic: u8, body: u8) {
    let bytes = if header & 0x06 == 0 {
        vec![0, 1, topic, 0, body]
    } else {
        vec![0, 1, topic, 0, body, 0, body]
    };
    runtime.packet(from, header, bytes).unwrap();
}

fn subscribe(runtime: &mut Runtime<'_>, from: ConnectionGeneration, topic: u8, qos: u8) {
    runtime
        .packet(from, 0x82, vec![0, 1, 0, 0, 1, topic, qos])
        .unwrap();
}

/// Serves the runtime until the store owes it nothing.
fn settle(runtime: &mut Runtime<'_>) {
    until(runtime, |r| r.inflight.is_empty() && r.inputs.is_empty());
}

/// Serves the runtime long enough for a thread of it to read the store.
fn quiet(runtime: &mut Runtime<'_>) {
    let until = Instant::now() + Duration::from_millis(200);
    while Instant::now() < until {
        pump(runtime);
    }
}

/// The payloads of the next `count` PUBLISH packets, those at QoS 1
/// acknowledged if `acknowledge`.
fn payloads(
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
/// issued again. A SUBSCRIBE received between the two waits, and brings it.
#[test]
fn a_subscribe_waits_for_the_second_issue_of_a_fenced_retained_message() {
    both_modes(|mode, runtime, _| {
        let (subscriber, mut subscribed) = client(runtime, b"subscriber", 8);
        let (publisher, _publishing) = client(runtime, b"publisher", 8);
        step_retained(runtime, publisher, &[TOPIC], b"a");
        fence_pending_retained(runtime);
        subscribe(runtime, subscriber, TOPIC, 0);
        quiet(runtime);
        deadlines_now(runtime);
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "a", "{mode}");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "b", "{mode}");
    });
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
        let (dying, mut dying_client) = peer(runtime);
        let connect = codec::Connect {
            keep_alive: 0,
            clean_start: true,
            expiry: SessionExpiry::OnDisconnect,
            will: Some(mqttiumd_contract::will::WillSpec {
                retain: false,
                qos: mqttiumd_contract::packet::Qos::AtMostOnce,
                topic: SharedBytes::copy_from(&[TOPIC], 1).unwrap(),
                payload: SharedBytes::copy_from(b"w", 1).unwrap(),
            }),
            ..connect_packet(b"dying")
        };
        runtime.connect(dying, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut dying_client).0, 0x20);
        publish(runtime, publisher, PLAIN, TOPIC, b'a');
        runtime.close(dying, "test_close").unwrap();
        assert_eq!(payloads(runtime, &mut subscribed, 2, true), "aw", "{mode}");
        publish(runtime, publisher, PLAIN, TOPIC, b'b');
        assert_eq!(payloads(runtime, &mut subscribed, 1, true), "b", "{mode}");
    });
}
