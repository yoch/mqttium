//! Rows of the register whose historical direct grade waited for a witness
//! (closing wave of lot 13), read on the wire at level 5 and at level 4:
//! the success CONNACK, Clean Start, a session kept after its connection,
//! the Message Expiry of a stored copy.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. No absence is read from a timeout: each
//! observation is the first packet of a sequence that ends with a positive
//! marker.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-pending-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
        ]);
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        Self { child, addr, dir }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            return;
        }
    }
}

fn bytes_field(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value);
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

/// The body of a CONNECT at `level` with the connect `flags` byte, an empty
/// property list at level 5, `client_id`, then `tail` as it is (Will
/// fields, or bytes the format does not allow).
fn connect_body(level: u8, flags: u8, client_id: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(level);
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    bytes_field(client_id, &mut body);
    body.extend_from_slice(tail);
    body
}

/// What a read of one packet gives.
#[derive(Debug, PartialEq, Eq)]
enum Read1 {
    Packet(u8, Vec<u8>),
    /// EOF or a reset: the broker closed the connection.
    Closed,
}

struct Client {
    stream: TcpStream,
}

impl Client {
    fn open(broker: &Broker) -> Self {
        let stream = TcpStream::connect(broker.addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Self { stream }
    }

    /// Writes `bytes`; a write the closed peer refuses is not an error here.
    fn send(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes);
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), ()> {
        match self.stream.read_exact(buf) {
            Ok(()) => Ok(()),
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::UnexpectedEof
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::BrokenPipe
                ) =>
            {
                Err(())
            }
            Err(e) => {
                panic!("conformance-guard: read-decided (no packet and no close in 5 s: {e})")
            }
        }
    }

    /// Whether the broker closes the connection within `limit`: end of
    /// stream or a reset. A packet, or silence until `limit`, leaves it open.
    fn closed_within(&mut self, limit: Duration) -> bool {
        // An interrupted read is retried until the same deadline; a
        // timed-out one is never a close.
        let deadline = std::time::Instant::now() + limit;
        let mut byte = [0u8; 1];
        let closed = loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                break false;
            }
            self.stream.set_read_timeout(Some(left)).unwrap();
            match self.stream.read(&mut byte) {
                Ok(0) => break true,
                Ok(_) => break false,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    break matches!(
                        e.kind(),
                        ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                            | ErrorKind::BrokenPipe
                    );
                }
            }
        };
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        closed
    }

    fn read(&mut self) -> Read1 {
        let mut first = [0u8; 1];
        if self.read_exact(&mut first).is_err() {
            return Read1::Closed;
        }
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let mut byte = [0u8; 1];
            if self.read_exact(&mut byte).is_err() {
                return Read1::Closed;
            }
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; length];
        if self.read_exact(&mut body).is_err() {
            return Read1::Closed;
        }
        Read1::Packet(first[0], body)
    }
}

/// A success CONNACK at `level`: return code / reason 0.
fn is_success(read: &Read1) -> bool {
    matches!(read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0)
}

fn connected(broker: &Broker, level: u8, client_id: &[u8]) -> Client {
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &connect_body(level, 0x02, client_id, &[])));
    let first = client.read();
    assert!(
        is_success(&first),
        "conformance-guard: connected ({first:02x?})"
    );
    client
}

fn subscribe_request(level: u8, packet_id: u16, filter: &[u8], options: u8) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    bytes_field(filter, &mut body);
    body.push(options);
    packet(0x82, &body)
}

/// A SUBSCRIBE of one filter, answered by a SUBACK granting `granted`.
fn subscribe(
    client: &mut Client,
    level: u8,
    packet_id: u16,
    filter: &[u8],
    options: u8,
    granted: u8,
) {
    client.send(&subscribe_request(level, packet_id, filter, options));
    let mut expected = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        expected.push(0);
    }
    expected.push(granted);
    assert_eq!(
        client.read(),
        Read1::Packet(0x90, expected),
        "conformance-guard: subscribed"
    );
}

/// A PUBLISH as the subscriber reads it.
#[derive(Debug)]
#[allow(dead_code)]
struct Forwarded {
    first: u8,
    topic: Vec<u8>,
    packet_id: Option<u16>,
    /// (identifier, value bytes) of each property, in order.
    properties: Vec<(u8, Vec<u8>)>,
    payload: Vec<u8>,
}

fn read_varint(bytes: &[u8]) -> (usize, usize) {
    let (mut value, mut shift) = (0usize, 0);
    for (index, byte) in bytes.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return (value, index + 1);
        }
        shift += 7;
    }
    panic!("a truncated variable byte integer");
}

/// Reads one PUBLISH (completing its QoS 1 or 2 exchange) with an independent
/// decoder of its variable header and properties.
fn forwarded(client: &mut Client, level: u8) -> Forwarded {
    let (first, body) = match client.read() {
        Read1::Packet(first, body) if first >> 4 == 3 => (first, body),
        other => panic!("conformance-guard: forwarded-publish ({other:02x?})"),
    };
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic = body[2..2 + length].to_vec();
    let mut at = 2 + length;
    let packet_id = (first & 0x06 != 0).then(|| {
        at += 2;
        u16::from_be_bytes([body[at - 2], body[at - 1]])
    });
    let mut properties = Vec::new();
    if level == V5 {
        let (total, used) = read_varint(&body[at..]);
        at += used;
        let end = at + total;
        while at < end {
            let id = body[at];
            at += 1;
            let size = match id {
                0x01 => 1,
                0x02 => 4,
                0x23 => 2,
                0x03 | 0x08 | 0x09 => 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]])),
                0x26 => {
                    let k = 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]]));
                    k + 2 + usize::from(u16::from_be_bytes([body[at + k], body[at + k + 1]]))
                }
                0x0b => read_varint(&body[at..]).1,
                _ => panic!("conformance-guard: known-property ({id:#04x})"),
            };
            properties.push((id, body[at..at + size].to_vec()));
            at += size;
        }
        assert_eq!(at, end, "conformance-guard: property-length");
    }
    let read = Forwarded {
        first,
        topic,
        packet_id,
        properties,
        payload: body[at..].to_vec(),
    };
    match (read.first >> 1) & 3 {
        1 => client.send(&packet(0x40, &read.packet_id.unwrap().to_be_bytes())),
        2 => {
            let id = read.packet_id.unwrap().to_be_bytes();
            client.send(&packet(0x50, &id));
            assert!(
                matches!(client.read(), Read1::Packet(0x62, rel) if rel[..2] == id),
                "conformance-guard: subscriber-pubrel"
            );
            client.send(&packet(0x70, &id));
        }
        _ => {}
    }
    read
}

/// A CONNECT at level 5 with the connect `flags`, the property bytes
/// `properties`, and `client_id`.
fn connect_v5(flags: u8, properties: &[u8], client_id: &[u8]) -> Vec<u8> {
    connect_v5_keep_alive(flags, 60, properties, client_id)
}

/// As `connect_v5`, with the Keep Alive `keep_alive` (seconds).
fn connect_v5_keep_alive(
    flags: u8,
    keep_alive: u16,
    properties: &[u8],
    client_id: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(V5);
    body.push(flags);
    body.extend_from_slice(&keep_alive.to_be_bytes());
    varint(properties.len(), &mut body);
    body.extend_from_slice(properties);
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
}

/// The Session Expiry Interval property of 300 s.
const EXPIRY_300: [u8; 5] = [0x11, 0, 0, 0x01, 0x2c];

/// Connects at level 5 and returns the client and the Session Present flag
/// of its success CONNACK.
fn session(broker: &Broker, flags: u8, client_id: &[u8]) -> (Client, bool) {
    let mut client = Client::open(broker);
    client.send(&connect_v5(flags, &EXPIRY_300, client_id));
    let read = client.read();
    assert!(
        is_success(&read),
        "conformance-guard: connected ({read:02x?})"
    );
    let Read1::Packet(_, body) = read else {
        unreachable!()
    };
    (client, body[0] & 1 == 1)
}

/// A PUBLISH of `topic` at `qos` (identifier `id` unless QoS 0), with the
/// level-5 property bytes `properties`.
fn publish(
    level: u8,
    qos: u8,
    id: u16,
    topic: &[u8],
    properties: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    if qos > 0 {
        body.extend_from_slice(&id.to_be_bytes());
    }
    if level == V5 {
        varint(properties.len(), &mut body);
        body.extend_from_slice(properties);
    }
    body.extend_from_slice(payload);
    packet(0x30 | (qos << 1), &body)
}

/// Publishes a QoS 1 message from `client` and waits for its PUBACK.
fn publish_acknowledged(
    client: &mut Client,
    level: u8,
    id: u16,
    topic: &[u8],
    properties: &[u8],
    payload: &[u8],
) {
    client.send(&publish(level, 1, id, topic, properties, payload));
    let read = client.read();
    assert!(
        matches!(&read, Read1::Packet(0x40, ack) if ack[..2] == id.to_be_bytes()),
        "conformance-guard: puback ({read:02x?})"
    );
}

/// Publishes the QoS 0 marker on `topic` and waits for the publisher's
/// PINGRESP, which follows the publication.
fn marker(publisher: &mut Client, level: u8, topic: &[u8]) {
    publisher.send(&publish(level, 0, 0, topic, &[], b"marker"));
    publisher.send(&[0xc0, 0]);
    assert_eq!(
        publisher.read(),
        Read1::Packet(0xd0, vec![]),
        "conformance-guard: pingresp"
    );
}

/// Whether `client` receives a delivery of `topic` with `payload` before
/// the fortieth of the markers `publisher` sends on `markers` (one every
/// 50 ms). A resumed stored message and a live one have no order between
/// them, so one marker is not a fence: forty are.
fn delivered_within_markers(
    client: &mut Client,
    publisher: &mut Client,
    level: u8,
    markers: &[u8],
    topic: &[u8],
    payload: &[u8],
) -> bool {
    for _ in 0..40 {
        marker(publisher, V5, markers);
        loop {
            let read = forwarded(client, level);
            if read.topic == topic && read.payload == payload {
                return true;
            }
            if read.topic == markers {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

/// Subscribes `filter` at QoS 0 on a resumed session, whose stored
/// deliveries may come before the SUBACK: reads up to the SUBACK,
/// acknowledging them, and returns whether one was `topic` with `payload`.
fn subscribe_resumed(
    client: &mut Client,
    level: u8,
    filter: &[u8],
    topic: &[u8],
    payload: &[u8],
) -> bool {
    client.send(&subscribe_request(level, 2, filter, 0));
    let mut seen = false;
    for _ in 0..8 {
        match client.read() {
            Read1::Packet(0x90, body) if body[..2] == [0, 2] => return seen,
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let mut at = 2 + length;
                if first & 6 != 0 {
                    client.send(&packet(0x40, &body[at..at + 2]));
                    at += 2;
                }
                if level == V5 {
                    let (properties, used) = read_varint(&body[at..]);
                    at += used + properties;
                }
                seen |= &body[2..2 + length] == topic && &body[at..] == payload;
            }
            other => panic!("conformance-guard: subscribed ({other:02x?})"),
        }
    }
    panic!("conformance-guard: subscribed (no SUBACK in 8 packets)");
}

#[test]
fn an_accepted_connect_is_answered_with_reason_0x00() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&connect_v5(0x02, &[], b"accepted"));
    let read = client.read();
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body.len() >= 3 && body[0] == 0 && body[1] == 0),
        "conformance-assert: connack-success-0 ({read:02x?})"
    );
}

#[test]
fn a_refusal_pipelined_behind_connect_comes_after_the_connack() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    // CONNECT, then a SUBSCRIBE whose options byte has the reserved bits
    // 7-6 set (malformed), in one write: the refusal waits for the CONNACK.
    let mut bytes = connect_v5(0x02, &[], b"pipelined");
    let mut body = 1u16.to_be_bytes().to_vec();
    body.push(0);
    bytes_field(b"p/t", &mut body);
    body.push(0xc0);
    bytes.extend_from_slice(&packet(0x82, &body));
    client.send(&bytes);
    let first = client.read();
    let second = client.read();
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] < 0x80)
            && (second == Read1::Closed
                || matches!(&second, Read1::Packet(0xe0, body) if body.first().is_some_and(|r| *r >= 0x80))),
        "conformance-assert: connack-before-disconnect ({first:02x?} then {second:02x?})"
    );
}

/// MQTT-3.14.0-1, the refused CONNECT: a CONNECT with the reserved flag
/// set, and a CONNECT with Will QoS 2, are each answered by a refusing
/// CONNACK or a bare close, never by a DISCONNECT, since no CONNACK below
/// 0x80 was sent.
#[test]
fn a_refused_connect_is_answered_by_no_disconnect() {
    let mut read = Vec::new();
    for flags in [0x03u8, 0x02 | 0x04 | 0x10] {
        let broker = Broker::start();
        let mut client = Client::open(&broker);
        let tail: &[u8] = if flags & 0x04 != 0 {
            &[0, 0, 3, b'w', b'/', b't', 0, 1, b'x']
        } else {
            &[]
        };
        let mut body = Vec::new();
        bytes_field(b"MQTT", &mut body);
        body.extend_from_slice(&[V5, flags, 0, 60, 0]);
        bytes_field(b"refused-connect", &mut body);
        body.extend_from_slice(tail);
        client.send(&packet(0x10, &body));
        let first = client.read();
        let second = if first == Read1::Closed {
            Read1::Closed
        } else {
            client.read()
        };
        read.push((flags, first, second));
    }
    assert!(
        read.iter().all(|(_, first, second)| {
            (*first == Read1::Closed
                || matches!(first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80))
                && *second == Read1::Closed
        }),
        "conformance-assert: no-disconnect-before-connack ({read:02x?})"
    );
}

/// The first answer to a level-5 CONNECT with the connect `flags`.
fn connect_answer(flags: u8, client_id: &[u8]) -> Read1 {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&connect_v5(flags, &[], client_id));
    client.read()
}

fn refused_or_closed(read: &Read1) -> bool {
    *read == Read1::Closed
        || matches!(read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80)
}

#[test]
fn will_qos_without_the_will_flag_is_refused() {
    let read = connect_answer(0x02 | 0x08, b"will-qos-bit");
    assert!(
        refused_or_closed(&read),
        "conformance-assert: v5-will-qos-without-flag-refused ({read:02x?})"
    );
}

#[test]
fn will_retain_without_the_will_flag_is_refused() {
    let read = connect_answer(0x02 | 0x20, b"will-retain-bit");
    assert!(
        refused_or_closed(&read),
        "conformance-assert: v5-will-retain-without-flag-refused ({read:02x?})"
    );
}

#[test]
fn no_local_keeps_a_client_s_own_publication_from_it() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"no-local");
    subscribe(&mut client, V5, 1, b"nl/t", 0x05, 1);
    subscribe(&mut client, V5, 2, b"nl/marker", 0, 0);
    client.send(&publish(V5, 0, 0, b"nl/t", &[], b"own"));
    let mut publisher = connected(&broker, V5, b"no-local-marker");
    // The client's own PINGREQ follows its PUBLISH: once answered, the
    // publication was taken before the marker is sent. A forward of the
    // client's own publication may come before the PINGRESP.
    client.send(&[0xc0, 0]);
    let mut own = false;
    loop {
        match client.read() {
            Read1::Packet(0xd0, _) => break,
            Read1::Packet(first, body) if first >> 4 == 3 && body[2..2 + 4] == *b"nl/t" => {
                own = true;
            }
            other => panic!("conformance-guard: pingresp ({other:02x?})"),
        }
    }
    marker(&mut publisher, V5, b"nl/marker");
    let read = forwarded(&mut client, V5);
    assert!(
        !own && read.topic == b"nl/marker",
        "conformance-assert: no-local-not-forwarded (own forwarded before the PINGRESP {own}, then first delivery on {:?})",
        String::from_utf8_lossy(&read.topic)
    );
}

/// The answer to a QoS 1 PUBLISH carrying the property bytes `properties`.
fn publish_answer(properties: &[u8], client_id: &[u8]) -> Read1 {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, client_id);
    client.send(&publish(V5, 1, 9, b"pp/t", properties, b"x"));
    client.read()
}

fn malformed_or_closed(read: &Read1) -> bool {
    *read == Read1::Closed
        || matches!(read, Read1::Packet(0xe0, body) if body.first().is_some_and(|r| *r >= 0x80))
}

#[test]
fn a_response_topic_must_be_utf8() {
    let read = publish_answer(&[0x08, 0, 3, b'r', b'/', 0xff], b"response-utf8");
    assert!(
        malformed_or_closed(&read),
        "conformance-assert: response-topic-utf8 ({read:02x?})"
    );
}

#[test]
fn a_response_topic_has_no_wildcard() {
    let read = publish_answer(&[0x08, 0, 3, b'r', b'/', b'#'], b"response-wildcard");
    assert!(
        malformed_or_closed(&read),
        "conformance-assert: response-topic-no-wildcard ({read:02x?})"
    );
}

#[test]
fn a_content_type_must_be_utf8() {
    let read = publish_answer(&[0x03, 0, 2, b'c', 0xff], b"content-utf8");
    assert!(
        malformed_or_closed(&read),
        "conformance-assert: content-type-utf8 ({read:02x?})"
    );
}

/// A level-5 client with Keep Alive 1 s sends a SUBSCRIBE whose options
/// byte is `options`: the DISCONNECT it reads, and the time from it to the
/// close (a connection left open is closed by Keep Alive, after 1.5 s).
fn refused_then(options: u8, client_id: &[u8]) -> (Read1, Read1, Duration) {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&connect_v5_keep_alive(0x02, 1, &[], client_id));
    let read = client.read();
    assert!(
        is_success(&read),
        "conformance-guard: connected ({read:02x?})"
    );
    client.send(&subscribe_request(V5, 1, b"e/t", options));
    let disconnect = client.read();
    let at = std::time::Instant::now();
    let after = client.read();
    (disconnect, after, at.elapsed())
}

#[test]
fn a_malformed_packet_closes_the_connection() {
    let (disconnect, after, elapsed) = refused_then(0xc0, b"malformed-closed");
    assert!(
        matches!(&disconnect, Read1::Packet(0xe0, body) if body.first() == Some(&0x81)),
        "conformance-guard: disconnect-0x81 ({disconnect:02x?})"
    );
    assert!(
        after == Read1::Closed && elapsed < Duration::from_millis(500),
        "conformance-assert: malformed-closed ({after:02x?} after {elapsed:?})"
    );
}

#[test]
fn a_server_disconnect_is_followed_by_the_close() {
    let (disconnect, after, elapsed) = refused_then(0x03, b"protocol-error-closed");
    assert!(
        matches!(&disconnect, Read1::Packet(0xe0, body) if body.first() == Some(&0x82)),
        "conformance-guard: disconnect-0x82 ({disconnect:02x?})"
    );
    assert!(
        after == Read1::Closed && elapsed < Duration::from_millis(500),
        "conformance-assert: disconnect-then-close ({after:02x?} after {elapsed:?})"
    );
}

#[test]
fn a_server_disconnect_carries_no_session_expiry() {
    let (disconnect, _, _) = refused_then(0xc0, b"disconnect-properties");
    let Read1::Packet(0xe0, body) = &disconnect else {
        panic!("conformance-guard: disconnect ({disconnect:02x?})");
    };
    let mut ids = Vec::new();
    if body.len() > 1 {
        let (total, used) = read_varint(&body[1..]);
        let (mut at, end) = (1 + used, 1 + used + total);
        assert_eq!(end, body.len(), "conformance-guard: property-length");
        while at < end {
            let id = body[at];
            at += 1;
            ids.push(id);
            at += match id {
                0x11 => 4,
                0x1f | 0x1c => 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]])),
                0x26 => {
                    let k = 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]]));
                    k + 2 + usize::from(u16::from_be_bytes([body[at + k], body[at + k + 1]]))
                }
                _ => panic!("conformance-guard: known-property ({id:#04x})"),
            };
        }
    }
    assert!(
        !ids.contains(&0x11),
        "conformance-assert: disconnect-no-session-expiry ({disconnect:02x?})"
    );
}

#[test]
fn packets_concatenated_in_one_write_are_all_read() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"concatenated-subscriber");
    subscribe(&mut subscriber, V5, 1, b"cc/t", 0, 0);
    let mut publisher = connected(&broker, V5, b"concatenated-publisher");
    let mut bytes = publish(V5, 0, 0, b"cc/t", &[], b"one");
    bytes.extend_from_slice(&publish(V5, 0, 0, b"cc/t", &[], b"two"));
    publisher.send(&bytes);
    std::thread::sleep(Duration::from_millis(100));
    publisher.send(&publish(V5, 0, 0, b"cc/t", &[], b"three"));
    let first = forwarded(&mut subscriber, V5).payload;
    let second = forwarded(&mut subscriber, V5).payload;
    assert!(
        first == b"one" && second == b"two",
        "conformance-assert: stream-lossless ({:?}, {:?})",
        String::from_utf8_lossy(&first),
        String::from_utf8_lossy(&second)
    );
}

#[test]
fn distinct_client_ids_name_distinct_sessions() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"session-alpha");
    subscribe(&mut first, V5, 1, b"id/t", 0, 0);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    // The same ClientId resumes its session; another one does not.
    let (_again, resumed) = session(&broker, 0x00, b"session-alpha");
    let (_second, present) = session(&broker, 0x00, b"session-beta");
    assert!(
        resumed && !present,
        "conformance-assert: client-id-identifies-session (alpha resumed {resumed}, beta present {present})"
    );
}

#[test]
fn a_session_whose_expiry_passed_is_discarded() {
    let broker = Broker::start();
    let mut first = Client::open(&broker);
    first.send(&connect_v5(0x02, &[0x11, 0, 0, 0, 1], b"short-session"));
    assert!(is_success(&first.read()), "conformance-guard: connected");
    subscribe(&mut first, V5, 1, b"ex/t", 0, 0);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    std::thread::sleep(Duration::from_millis(2500));
    let (_second, present) = session(&broker, 0x00, b"short-session");
    assert!(!present, "conformance-assert: expired-session-discarded");
}

/// A subscriber of Receive Maximum `maximum` subscribed to `rm/t` at QoS 1
/// and `rm/marker` at QoS 0; `maximum + 1` QoS 1 publications, then ten
/// rounds of a QoS 0 marker 50 ms apart (a QoS 1 delivery may follow a
/// marker sent after it). Returns how many `rm/t` deliveries it read,
/// acknowledging none.
fn within_receive_maximum(maximum: u16, client_id: &[u8]) -> usize {
    let broker = Broker::start();
    let mut subscriber = Client::open(&broker);
    let mut properties = vec![0x21];
    properties.extend_from_slice(&maximum.to_be_bytes());
    subscriber.send(&connect_v5(0x02, &properties, client_id));
    assert!(
        is_success(&subscriber.read()),
        "conformance-guard: connected"
    );
    subscribe(&mut subscriber, V5, 1, b"rm/t", 1, 1);
    subscribe(&mut subscriber, V5, 2, b"rm/marker", 0, 0);
    let mut publisher = connected(&broker, V5, b"rm-publisher");
    for id in 1..=maximum + 1 {
        publish_acknowledged(&mut publisher, V5, id, b"rm/t", &[], b"q");
    }
    let mut count = 0;
    for _ in 0..10 {
        marker(&mut publisher, V5, b"rm/marker");
        loop {
            let Read1::Packet(first, body) = subscriber.read() else {
                panic!("conformance-guard: delivery");
            };
            assert!(first >> 4 == 3, "conformance-guard: publish ({first:02x})");
            let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
            if body[2..2 + length] == *b"rm/marker" {
                break;
            }
            count += 1;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    count
}

/// The QoS 2 half of the Receive Maximum: maximum 1, two QoS 2 deliveries.
/// The subscriber answers the first PUBLISH with a positive PUBREC and reads
/// the PUBREL, but sends no PUBCOMP: over ten marker rounds the second
/// PUBLISH is not sent, the first exchange still counting.
#[test]
fn an_unfinished_qos2_exchange_stays_within_the_receive_maximum() {
    let broker = Broker::start();
    let mut subscriber = Client::open(&broker);
    subscriber.send(&connect_v5(0x02, &[0x21, 0, 1], b"rm-qos2"));
    assert!(
        is_success(&subscriber.read()),
        "conformance-guard: connected"
    );
    subscribe(&mut subscriber, V5, 1, b"rm/t", 2, 2);
    subscribe(&mut subscriber, V5, 2, b"rm/marker", 0, 0);
    let mut publisher = connected(&broker, V5, b"rm-qos2-publisher");
    for id in 1..=2u16 {
        publisher.send(&publish(V5, 2, id, b"rm/t", &[], b"q"));
        let read = publisher.read();
        assert!(
            matches!(&read, Read1::Packet(0x50, ack) if ack[..2] == id.to_be_bytes()),
            "conformance-guard: pubrec ({read:02x?})"
        );
        publisher.send(&packet(0x62, &id.to_be_bytes()));
        let read = publisher.read();
        assert!(
            matches!(&read, Read1::Packet(0x70, ack) if ack[..2] == id.to_be_bytes()),
            "conformance-guard: pubcomp ({read:02x?})"
        );
    }
    let Read1::Packet(first, body) = subscriber.read() else {
        panic!("conformance-guard: delivery");
    };
    assert_eq!(first, 0x34, "conformance-guard: first-qos2-send");
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let id = [body[2 + length], body[3 + length]];
    subscriber.send(&packet(0x50, &id));
    let (mut count, mut pubrel) = (0, false);
    for _ in 0..10 {
        marker(&mut publisher, V5, b"rm/marker");
        loop {
            let Read1::Packet(first, body) = subscriber.read() else {
                panic!("conformance-guard: delivery");
            };
            if first == 0x62 && body[..2] == id {
                pubrel = true;
                continue;
            }
            assert!(first >> 4 == 3, "conformance-guard: publish ({first:02x})");
            let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
            if body[2..2 + length] == *b"rm/marker" {
                break;
            }
            count += 1;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(pubrel, "conformance-guard: pubrel-read");
    assert!(
        count == 0,
        "conformance-assert: qos2-within-receive-maximum ({count} sent while PUBCOMP is owed, maximum 1)"
    );
}

/// MQTT-3.1.2-25: a subscriber of Maximum Packet Size 128 and Receive
/// Maximum 1; a QoS 1 message of 300 bytes, then a short one. The large one
/// is never sent, and the delivery behaves as completed: the short one is
/// sent within forty marker rounds, its Receive Maximum slot not held.
#[test]
fn a_too_large_delivery_is_discarded_as_if_completed() {
    let broker = Broker::start();
    let mut subscriber = Client::open(&broker);
    subscriber.send(&connect_v5(
        0x02,
        &[0x21, 0, 1, 0x27, 0, 0, 0, 128],
        b"too-large",
    ));
    assert!(
        is_success(&subscriber.read()),
        "conformance-guard: connected"
    );
    subscribe(&mut subscriber, V5, 1, b"tl/t", 1, 1);
    subscribe(&mut subscriber, V5, 2, b"tl/m", 0, 0);
    let mut publisher = connected(&broker, V5, b"too-large-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"tl/t", &[], &[b'L'; 300]);
    publish_acknowledged(&mut publisher, V5, 2, b"tl/t", &[], b"short");
    let mut read = Vec::new();
    for _ in 0..40 {
        marker(&mut publisher, V5, b"tl/m");
        loop {
            let Read1::Packet(first, body) = subscriber.read() else {
                panic!("conformance-guard: delivery (read {read:02x?})");
            };
            assert!(first >> 4 == 3, "conformance-guard: publish ({first:02x})");
            let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
            if body[2..2 + length] == *b"tl/m" {
                break;
            }
            read.push(body);
        }
        if read.iter().any(|body| body.ends_with(b"short")) {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        !read.iter().any(|body| body.len() > 128),
        "conformance-assert: too-large-not-sent ({} read)",
        read.len()
    );
    assert!(
        read.len() == 1 && read[0].ends_with(b"short"),
        "conformance-assert: discarded-as-completed (read {read:02x?})"
    );
}

#[test]
fn unacknowledged_publishes_stay_within_the_receive_maximum() {
    let count = within_receive_maximum(1, b"rm-one");
    assert!(
        count == 1,
        "conformance-assert: within-receive-maximum ({count} of 2 sent unacknowledged, maximum 1)"
    );
}

#[test]
fn the_initial_send_quota_does_not_exceed_the_receive_maximum() {
    // Non-zero and not above the maximum: one or two of three.
    let count = within_receive_maximum(2, b"rm-two");
    assert!(
        (1..=2).contains(&count),
        "conformance-assert: initial-quota-within-receive-maximum ({count} of 3 sent unacknowledged, maximum 2)"
    );
}

#[test]
fn a_send_quota_at_zero_sends_no_qos1_publish() {
    let count = within_receive_maximum(1, b"rm-zero");
    assert!(
        count == 1,
        "conformance-assert: quota-zero-stops ({count} of 2 sent with one unacknowledged, maximum 1)"
    );
}

#[test]
fn an_unacknowledged_qos1_publish_is_sent_again() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"unacknowledged");
    subscribe(&mut first, V5, 1, b"ua/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"unacknowledged-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"ua/t", &[], b"owed");
    let read = first.read();
    assert!(
        matches!(&read, Read1::Packet(sent, _) if *sent & 0x06 == 0x02),
        "conformance-guard: first-delivery ({read:02x?})"
    );
    // Not acknowledged: the connection is lost.
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let (mut second, present) = session(&broker, 0x00, b"unacknowledged");
    assert!(present, "conformance-guard: resumed");
    let delivered = subscribe_resumed(&mut second, V5, b"ua/marker", b"ua/t", b"owed")
        || delivered_within_markers(
            &mut second,
            &mut publisher,
            V5,
            b"ua/marker",
            b"ua/t",
            b"owed",
        );
    assert!(delivered, "conformance-assert: unacknowledged-kept");
}

#[test]
fn a_redelivered_publish_has_dup_1() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"redelivery");
    subscribe(&mut first, V5, 1, b"rd/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"redelivery-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"rd/t", &[], b"again");
    let read = first.read();
    let Read1::Packet(sent, body) = &read else {
        panic!("conformance-guard: first-delivery ({read:02x?})");
    };
    assert!(
        *sent & 0x0e == 0x02,
        "conformance-guard: first-send-qos1-dup0 ({sent:02x})"
    );
    let id = [body[6], body[7]];
    // Not acknowledged: the connection is lost.
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let (mut second, present) = session(&broker, 0x00, b"redelivery");
    assert!(present, "conformance-guard: resumed");
    let again = second.read();
    assert!(
        matches!(&again, Read1::Packet(first, body) if *first & 0x0e == 0x0a && body[6..8] == id),
        "conformance-assert: redelivery-dup-1 ({again:02x?})"
    );
}

#[test]
fn a_connack_refusal_closes_the_connection() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    // Will Flag 1, Will QoS 2 (beyond the profile): CONNACK 0x9B.
    let mut bytes = connect_v5(0x02 | 0x04 | 0x10, &[], b"will-qos-2");
    let mut tail = vec![0];
    bytes_field(b"w/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let mut body = bytes[2..].to_vec();
    body.extend_from_slice(&tail);
    bytes = packet(0x10, &body);
    client.send(&bytes);
    let refused = client.read();
    assert!(
        matches!(&refused, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x9b),
        "conformance-guard: connack-0x9b ({refused:02x?})"
    );
    let at = std::time::Instant::now();
    let after = client.read();
    let elapsed = at.elapsed();
    assert!(
        after == Read1::Closed && elapsed < Duration::from_secs(1),
        "conformance-assert: refusal-connack-closes ({after:02x?} after {elapsed:?})"
    );
}

#[test]
fn nothing_follows_a_server_disconnect() {
    let (disconnect, after, _) = refused_then(0xc0, b"nothing-after");
    assert!(
        matches!(&disconnect, Read1::Packet(0xe0, _)),
        "conformance-guard: disconnect ({disconnect:02x?})"
    );
    assert_eq!(
        after,
        Read1::Closed,
        "conformance-assert: nothing-after-disconnect"
    );
}

/// The Packet Identifiers of two QoS 1 deliveries a subscriber at `level`
/// reads without acknowledging them.
fn two_delivery_identifiers(level: u8) -> [[u8; 2]; 2] {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"identifiers");
    subscribe(&mut subscriber, level, 1, b"pi/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"identifiers-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"pi/t", &[], b"one");
    publish_acknowledged(&mut publisher, V5, 2, b"pi/t", &[], b"two");
    let mut ids = [[0u8; 2]; 2];
    for id in &mut ids {
        let read = subscriber.read();
        let Read1::Packet(first, body) = &read else {
            panic!("conformance-guard: delivery ({read:02x?})");
        };
        assert!(
            *first >> 4 == 3 && *first & 6 == 2,
            "conformance-guard: qos1 ({first:02x})"
        );
        *id = [body[6], body[7]];
    }
    ids
}

#[test]
fn outgoing_identifiers_are_non_zero_and_unused() {
    let ids = two_delivery_identifiers(V5);
    assert!(
        ids.iter().all(|id| *id != [0, 0]),
        "conformance-assert: identifiers-non-zero ({ids:02x?})"
    );
    assert!(
        ids[0] != ids[1],
        "conformance-assert: identifiers-unused ({ids:02x?})"
    );
}

#[test]
fn legacy_outgoing_identifiers_are_non_zero_and_unused() {
    let ids = two_delivery_identifiers(V311);
    assert!(
        ids.iter().all(|id| *id != [0, 0]),
        "conformance-assert: legacy-identifiers-non-zero ({ids:02x?})"
    );
    assert!(
        ids[0] != ids[1],
        "conformance-assert: legacy-identifiers-unused ({ids:02x?})"
    );
}

/// Subscribes `held` and `mk/x`, unsubscribes `removed`: the UNSUBACK, then
/// the first delivery after publications on `published` and `mk/x`.
fn unsubscribe_exact_with(
    level: u8,
    held: &[u8],
    removed: &[u8],
    published: &[u8],
) -> (Read1, Forwarded) {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"exact-unsubscriber");
    subscribe(&mut client, level, 1, held, 0, 0);
    subscribe(&mut client, level, 2, b"mk/x", 0, 0);
    let mut body = 3u16.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    bytes_field(removed, &mut body);
    client.send(&packet(0xa2, &body));
    let unsuback = client.read();
    let mut publisher = connected(&broker, V5, b"exact-publisher");
    publisher.send(&publish(V5, 0, 0, published, &[], b"kept"));
    marker(&mut publisher, V5, b"mk/x");
    (unsuback, forwarded(&mut client, level))
}

#[test]
fn an_unsubscribe_filter_is_compared_character_by_character() {
    // Both directions: a concrete UNSUBSCRIBE filter does not remove a held
    // wildcard filter, and a wildcard UNSUBSCRIBE filter does not remove a
    // held concrete one.
    for (held, removed, published) in [
        (&b"uc/+"[..], &b"uc/t"[..], &b"uc/t"[..]),
        (b"uc/a", b"uc/+", b"uc/a"),
    ] {
        let (unsuback, first) = unsubscribe_exact_with(V5, held, removed, published);
        assert!(
            unsuback == Read1::Packet(0xb0, vec![0, 3, 0, 0x11]) && first.topic == published,
            "conformance-assert: unsubscribe-exact-match ({unsuback:02x?}, first delivery on {:?})",
            String::from_utf8_lossy(&first.topic)
        );
    }
}

#[test]
fn a_legacy_unsubscribe_filter_is_compared_character_by_character() {
    for (held, removed, published) in [
        (&b"uc/+"[..], &b"uc/t"[..], &b"uc/t"[..]),
        (b"uc/a", b"uc/+", b"uc/a"),
    ] {
        let (unsuback, first) = unsubscribe_exact_with(V311, held, removed, published);
        assert!(
            unsuback == Read1::Packet(0xb0, vec![0, 3]) && first.topic == published,
            "conformance-assert: legacy-unsubscribe-exact-match ({unsuback:02x?}, first delivery on {:?})",
            String::from_utf8_lossy(&first.topic)
        );
    }
}

/// A subscriber of `#` and `+/t`: its first delivery after QoS 0
/// publications on `$d/t` then the marker `m/t`.
fn after_dollar_topic(level: u8) -> Forwarded {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"dollar-subscriber");
    subscribe(&mut subscriber, level, 1, b"#", 0, 0);
    subscribe(&mut subscriber, level, 2, b"+/t", 0, 0);
    let mut publisher = connected(&broker, V5, b"dollar-publisher");
    publisher.send(&publish(V5, 0, 0, b"$d/t", &[], b"dollar"));
    marker(&mut publisher, V5, b"m/t");
    forwarded(&mut subscriber, level)
}

#[test]
fn a_wildcard_filter_does_not_match_a_dollar_topic() {
    let read = after_dollar_topic(V5);
    assert!(
        read.topic == b"m/t",
        "conformance-assert: dollar-not-matched (first delivery on {:?})",
        String::from_utf8_lossy(&read.topic)
    );
}

#[test]
fn a_legacy_wildcard_filter_does_not_match_a_dollar_topic() {
    let read = after_dollar_topic(V311);
    assert!(
        read.topic == b"m/t",
        "conformance-assert: legacy-dollar-not-matched (first delivery on {:?})",
        String::from_utf8_lossy(&read.topic)
    );
}

/// The first byte of the delivery of a QoS 1 publication on `q/t` to a
/// subscriber at `level` subscribed to `filters` (filter, options).
fn delivered_first(level: u8, filters: &[(&[u8], u8)]) -> u8 {
    delivered_first_at(level, filters, 1)
}

/// As `delivered_first`, the publication at `qos` (0 or 1).
fn delivered_first_at(level: u8, filters: &[(&[u8], u8)], qos: u8) -> u8 {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"qos-subscriber");
    for (id, (filter, options)) in filters.iter().enumerate() {
        subscribe(
            &mut subscriber,
            level,
            id as u16 + 1,
            filter,
            *options,
            *options & 3,
        );
    }
    let mut publisher = connected(&broker, V5, b"qos-publisher");
    if qos == 0 {
        marker(&mut publisher, V5, b"q/t");
    } else {
        publish_acknowledged(&mut publisher, V5, 1, b"q/t", &[], b"q");
    }
    forwarded(&mut subscriber, level).first
}

#[test]
fn a_delivery_has_the_minimum_of_the_publication_and_subscription_qos() {
    // Both directions: a QoS 1 publication to a QoS 0 grant, a QoS 0
    // publication to a QoS 2 grant.
    let first = delivered_first(V5, &[(b"q/t", 0)]);
    assert!(
        first & 6 == 0,
        "conformance-assert: delivered-qos-minimum ({first:02x})"
    );
    let first = delivered_first_at(V5, &[(b"q/t", 2)], 0);
    assert!(
        first & 6 == 0,
        "conformance-assert: delivered-qos-minimum-publication ({first:02x})"
    );
}

#[test]
fn a_legacy_delivery_has_the_minimum_of_the_publication_and_subscription_qos() {
    let first = delivered_first(V311, &[(b"q/t", 0)]);
    assert!(
        first & 6 == 0,
        "conformance-assert: legacy-delivered-qos-minimum ({first:02x})"
    );
    let first = delivered_first_at(V311, &[(b"q/t", 2)], 0);
    assert!(
        first & 6 == 0,
        "conformance-assert: legacy-delivered-qos-minimum-publication ({first:02x})"
    );
}

#[test]
fn an_identical_subscription_replaces_the_existing_one() {
    let first = delivered_first(V5, &[(b"q/t", 1), (b"q/t", 0)]);
    assert!(
        first & 6 == 0,
        "conformance-assert: subscription-replaced ({first:02x})"
    );
}

#[test]
fn overlapping_subscriptions_deliver_at_their_maximum_qos() {
    // Both orders: the maximum, not the first-created or the wildcard
    // subscription's QoS.
    for order in [[(&b"q/+"[..], 1), (b"q/t", 0)], [(b"q/+", 0), (b"q/t", 1)]] {
        let first = delivered_first(V5, &order);
        assert!(
            first & 6 == 2,
            "conformance-assert: overlap-maximum-qos ({order:?}: {first:02x})"
        );
    }
}

#[test]
fn legacy_overlapping_subscriptions_deliver_at_their_maximum_qos() {
    // Both orders: the maximum, not the first-created or the wildcard
    // subscription's QoS.
    for order in [[(&b"q/+"[..], 1), (b"q/t", 0)], [(b"q/+", 0), (b"q/t", 1)]] {
        let first = delivered_first(V311, &order);
        assert!(
            first & 6 == 2,
            "conformance-assert: legacy-overlap-maximum-qos ({order:?}: {first:02x})"
        );
    }
}

/// Payloads `subscriber` reads on topics other than `markers` while
/// `publisher` sends up to 40 QoS 0 markers 50 ms apart, stopping
/// `extra` rounds after every payload of `wanted` was seen. A QoS 1 or 2
/// publication waits for its commit and may follow a QoS 0 marker sent
/// after it on another topic: one marker is no fence.
fn payloads_within_markers(
    subscriber: &mut Client,
    publisher: &mut Client,
    markers: &[u8],
    wanted: &[&[u8]],
    extra: usize,
) -> Vec<Vec<u8>> {
    let mut payloads: Vec<Vec<u8>> = Vec::new();
    let mut after = None;
    for _ in 0..40 {
        marker(publisher, V5, markers);
        loop {
            let read = forwarded(subscriber, V5);
            if read.topic == markers {
                break;
            }
            payloads.push(read.payload);
        }
        if after.is_none() && wanted.iter().all(|w| payloads.iter().any(|p| p == w)) {
            after = Some(0);
        }
        if let Some(n) = after.as_mut() {
            if *n == extra {
                break;
            }
            *n += 1;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    payloads
}

#[test]
fn a_suback_code_is_the_qos_granted() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"granted");
    subscriber.send(&subscribe_request(V5, 1, b"gq/t", 1));
    let suback = subscriber.read();
    let Read1::Packet(0x90, body) = &suback else {
        panic!("conformance-guard: suback ({suback:02x?})");
    };
    let code = body[3];
    let mut publisher = connected(&broker, V5, b"granted-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"gq/t", &[], b"q");
    let delivered = (forwarded(&mut subscriber, V5).first >> 1) & 3;
    assert!(
        code == delivered,
        "conformance-assert: suback-code-is-granted-qos (code {code:#04x}, a QoS 1 publication delivered at QoS {delivered})"
    );
}

/// MQTT-3.1.2-6: a CONNECT with Clean Start 0 and a ClientID that no session
/// has is accepted with Session Present 0, and the session it created is
/// there for the next connection (Session Present 1).
#[test]
fn clean_start_0_without_a_session_creates_a_new_one() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&connect_v5(0x00, &EXPIRY_300, b"cs0-new"));
    let read = client.read();
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [0, 0]),
        "conformance-assert: new-session-created ({read:02x?})"
    );
    client.send(&[0xe0, 0]);
    assert_eq!(
        client.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let (_again, present) = session(&broker, 0x00, b"cs0-new");
    assert!(present, "the session created is resumed");
}

#[test]
fn clean_start_is_processed_both_ways() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"processed");
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let (mut second, resumed) = session(&broker, 0x00, b"processed");
    second.send(&[0xe0, 0]);
    assert_eq!(
        second.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let (_third, replaced) = session(&broker, 0x02, b"processed");
    assert!(
        resumed && !replaced,
        "conformance-assert: clean-start-processed (Clean Start 0: Session Present {resumed}; Clean Start 1: {replaced})"
    );
}

/// A publisher at QoS `qos` sends two PUBLISHes of identifier 5 on `ri/t`,
/// the second after the first exchange completed: the answer to the second,
/// and the payloads the subscriber reads up to the marker.
fn identifier_reused(qos: u8, client_id: &[u8]) -> (Read1, Vec<Vec<u8>>) {
    identifier_reused_at(V5, qos, client_id)
}

/// As `identifier_reused`, the publisher at `level`.
fn identifier_reused_at(level: u8, qos: u8, client_id: &[u8]) -> (Read1, Vec<Vec<u8>>) {
    identifier_reused_with_dup(level, qos, client_id, false)
}

/// As `identifier_reused_at`, the reused PUBLISH sent with DUP `dup`.
fn identifier_reused_with_dup(
    level: u8,
    qos: u8,
    client_id: &[u8],
    dup: bool,
) -> (Read1, Vec<Vec<u8>>) {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, client_id);
    subscribe(&mut subscriber, V5, 1, b"ri/t", 0, 0);
    subscribe(&mut subscriber, V5, 2, b"ri/marker", 0, 0);
    let mut publisher = connected(&broker, level, b"reuse-publisher");
    publisher.send(&publish(level, qos, 5, b"ri/t", &[], b"one"));
    let first = publisher.read();
    if qos == 2 {
        assert_eq!(
            first,
            Read1::Packet(0x50, vec![0, 5]),
            "conformance-guard: pubrec"
        );
        publisher.send(&[0x62, 2, 0, 5]);
        assert_eq!(
            publisher.read(),
            Read1::Packet(0x70, vec![0, 5]),
            "conformance-guard: pubcomp"
        );
    } else {
        assert_eq!(
            first,
            Read1::Packet(0x40, vec![0, 5]),
            "conformance-guard: puback"
        );
    }
    let mut reused = publish(level, qos, 5, b"ri/t", &[], b"two");
    if dup {
        reused[0] |= 0x08;
    }
    publisher.send(&reused);
    let answer = publisher.read();
    if qos == 2 && answer == Read1::Packet(0x50, vec![0, 5]) {
        publisher.send(&[0x62, 2, 0, 5]);
        assert_eq!(
            publisher.read(),
            Read1::Packet(0x70, vec![0, 5]),
            "conformance-guard: pubcomp"
        );
    }
    let payloads = payloads_within_markers(
        &mut subscriber,
        &mut publisher,
        b"ri/marker",
        &[b"one", b"two"],
        0,
    );
    (answer, payloads)
}

#[test]
fn a_qos1_identifier_reused_after_its_puback_is_a_new_message() {
    let (answer, payloads) = identifier_reused(1, b"reuse-1");
    assert!(
        answer == Read1::Packet(0x40, vec![0, 5]) && payloads == [b"one".to_vec(), b"two".to_vec()],
        "conformance-assert: qos1-reuse-is-new ({answer:02x?}, {payloads:?})"
    );
}

#[test]
fn a_qos2_identifier_reused_after_its_pubcomp_is_a_new_message() {
    let (answer, payloads) = identifier_reused(2, b"reuse-2");
    assert!(
        answer == Read1::Packet(0x50, vec![0, 5]) && payloads == [b"one".to_vec(), b"two".to_vec()],
        "conformance-assert: qos2-reuse-is-new ({answer:02x?}, {payloads:?})"
    );
}

#[test]
fn a_qos2_publish_resent_before_its_pubrel_is_answered_by_pubrec_only() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"resent-subscriber");
    subscribe(&mut subscriber, V5, 1, b"rs/t", 0, 0);
    subscribe(&mut subscriber, V5, 2, b"rs/marker", 0, 0);
    let mut publisher = connected(&broker, V5, b"resent-publisher");
    publisher.send(&publish(V5, 2, 7, b"rs/t", &[], b"once"));
    assert_eq!(
        publisher.read(),
        Read1::Packet(0x50, vec![0, 7]),
        "conformance-guard: pubrec"
    );
    let mut again = publish(V5, 2, 7, b"rs/t", &[], b"once");
    again[0] |= 0x08;
    publisher.send(&again);
    let answer = publisher.read();
    publisher.send(&[0x62, 2, 0, 7]);
    let complete = publisher.read();
    // Up to ten rounds after the delivery: a second one would show there.
    let payloads = payloads_within_markers(
        &mut subscriber,
        &mut publisher,
        b"rs/marker",
        &[b"once"],
        10,
    );
    assert!(
        answer == Read1::Packet(0x50, vec![0, 7])
            && complete == Read1::Packet(0x70, vec![0, 7])
            && payloads == [b"once".to_vec()],
        "conformance-assert: resent-qos2-pubrec-only ({answer:02x?}, {complete:02x?}, {payloads:?})"
    );
}

/// A level-4 CONNECT with CleanSession 0: the client and Session Present.
fn legacy_session(broker: &Broker, client_id: &[u8]) -> (Client, bool) {
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &connect_body(V311, 0x00, client_id, &[])));
    let read = client.read();
    assert!(
        is_success(&read),
        "conformance-guard: connected ({read:02x?})"
    );
    let Read1::Packet(_, body) = read else {
        unreachable!()
    };
    (client, body[0] & 1 == 1)
}

#[test]
fn a_message_is_added_to_a_legacy_offline_session() {
    let broker = Broker::start();
    let (mut first, _) = legacy_session(&broker, b"legacy-offline");
    subscribe(&mut first, V311, 1, b"lo/t", 1, 1);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"legacy-offline-publisher");
    publish_acknowledged(&mut publisher, V5, 4, b"lo/t", &[], b"owed");
    let (mut second, present) = legacy_session(&broker, b"legacy-offline");
    assert!(present, "conformance-guard: resumed");
    let delivered = subscribe_resumed(&mut second, V311, b"lo/marker", b"lo/t", b"owed")
        || delivered_within_markers(
            &mut second,
            &mut publisher,
            V311,
            b"lo/marker",
            b"lo/t",
            b"owed",
        );
    assert!(
        delivered,
        "conformance-assert: legacy-offline-session-gets-message"
    );
}

#[test]
fn a_legacy_redelivered_publish_has_dup_1() {
    let broker = Broker::start();
    let (mut first, _) = legacy_session(&broker, b"legacy-redelivery");
    subscribe(&mut first, V311, 1, b"lr/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"legacy-redelivery-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"lr/t", &[], b"again");
    let read = first.read();
    let Read1::Packet(sent, body) = &read else {
        panic!("conformance-guard: first-delivery ({read:02x?})");
    };
    assert!(
        *sent & 0x0e == 0x02,
        "conformance-guard: first-send-qos1-dup0 ({sent:02x})"
    );
    let id = [body[6], body[7]];
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let (mut second, present) = legacy_session(&broker, b"legacy-redelivery");
    assert!(present, "conformance-guard: resumed");
    let again = second.read();
    assert!(
        matches!(&again, Read1::Packet(first, body) if *first & 0x0e == 0x0a && body[6..8] == id),
        "conformance-assert: legacy-redelivery-dup-1 ({again:02x?})"
    );
}

#[test]
fn a_legacy_qos1_identifier_reused_after_its_puback_is_a_new_message() {
    // "Irrespective of the setting of its DUP flag": the reused identifier
    // arrives once with DUP 0 and once with DUP 1, and is a new message both
    // times.
    for dup in [false, true] {
        let (answer, payloads) = identifier_reused_with_dup(V311, 1, b"legacy-reuse-1", dup);
        assert!(
            answer == Read1::Packet(0x40, vec![0, 5])
                && payloads == [b"one".to_vec(), b"two".to_vec()],
            "conformance-assert: legacy-qos1-reuse-is-new (DUP {dup}: {answer:02x?}, {payloads:?})"
        );
    }
}

#[test]
fn a_legacy_subscribe_is_answered_with_a_suback() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"legacy-suback-answer");
    client.send(&subscribe_request(V311, 0x0102, b"sa/t", 1));
    let read = client.read();
    assert!(
        matches!(&read, Read1::Packet(0x90, body) if body[..2] == [1, 2]),
        "conformance-assert: legacy-suback-sent ({read:02x?})"
    );
}

#[test]
fn a_legacy_unsubscribe_is_answered_with_an_unsuback() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"legacy-unsuback-answer");
    let mut body = 0x0304u16.to_be_bytes().to_vec();
    bytes_field(b"x/none", &mut body);
    client.send(&packet(0xa2, &body));
    let read = client.read();
    assert_eq!(
        read,
        Read1::Packet(0xb0, vec![3, 4]),
        "conformance-assert: legacy-unsuback-sent"
    );
}

#[test]
fn a_legacy_publish_topic_name_has_no_wildcard() {
    for topic in [&b"a/+"[..], b"a/#"] {
        let broker = Broker::start();
        let mut client = connected(&broker, V311, b"legacy-wildcard-topic");
        client.send(&publish(V311, 1, 6, topic, &[], b"x"));
        let read = client.read();
        assert_eq!(
            read,
            Read1::Closed,
            "conformance-assert: legacy-topic-name-no-wildcard ({})",
            String::from_utf8_lossy(topic)
        );
    }
}

#[test]
fn clean_start_1_discards_the_stored_session() {
    let broker = Broker::start();
    let (mut first, present) = session(&broker, 0x02, b"clean-client");
    assert!(!present, "conformance-guard: fresh-session");
    subscribe(&mut first, V5, 1, b"cs/old", 0, 0);
    // DISCONNECT 0x00: the session (expiry 300 s) is kept.
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let (mut second, present) = session(&broker, 0x02, b"clean-client");
    subscribe(&mut second, V5, 2, b"cs/marker", 0, 0);
    let mut publisher = connected(&broker, V5, b"clean-publisher");
    publisher.send(&publish(V5, 0, 0, b"cs/old", &[], b"old"));
    marker(&mut publisher, V5, b"cs/marker");
    let read = forwarded(&mut second, V5);
    assert!(
        read.topic == b"cs/marker",
        "conformance-assert: clean-start-new-session (first delivery on {:?})",
        String::from_utf8_lossy(&read.topic)
    );
    assert!(
        !present,
        "conformance-assert: clean-start-session-present-0"
    );
}

#[test]
fn clean_start_0_resumes_the_stored_session() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"resume-client");
    subscribe(&mut first, V5, 1, b"cr/old", 0, 0);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let (mut second, present) = session(&broker, 0x00, b"resume-client");
    subscribe(&mut second, V5, 2, b"cr/marker", 0, 0);
    let mut publisher = connected(&broker, V5, b"resume-publisher");
    publisher.send(&publish(V5, 0, 0, b"cr/old", &[], b"old"));
    marker(&mut publisher, V5, b"cr/marker");
    let read = forwarded(&mut second, V5);
    assert!(
        read.topic == b"cr/old",
        "conformance-assert: clean-start-0-resumes (first delivery on {:?})",
        String::from_utf8_lossy(&read.topic)
    );
    assert!(present, "conformance-assert: stored-session-present-1");
}

#[test]
fn a_taken_over_connection_gets_disconnect_0x8e() {
    let broker = Broker::start();
    let mut old = connected(&broker, V5, b"taken-over");
    // The new CONNECT is sent and the old connection judged before the new
    // CONNACK is read: a broker that keeps the old connection open may not
    // complete the new one.
    let mut new = Client::open(&broker);
    new.send(&packet(0x10, &connect_body(V5, 0x02, b"taken-over", &[])));
    let read = old.read();
    assert!(
        matches!(&read, Read1::Packet(0xe0, body) if body.first() == Some(&0x8e)),
        "conformance-assert: takeover-disconnect-0x8e ({read:02x?})"
    );
    // The MUST of the statement: the existing Network Connection is closed.
    assert!(
        old.closed_within(Duration::from_secs(3)),
        "conformance-assert: takeover-old-connection-closed"
    );
    let connack = new.read();
    assert!(
        is_success(&connack),
        "conformance-guard: new-connected ({connack:02x?})"
    );
}

#[test]
fn the_connack_comes_before_any_other_packet() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    let mut bytes = connect_v5(0x02, &[], b"connack-first");
    bytes.extend_from_slice(&[0xc0, 0]);
    client.send(&bytes);
    let first = client.read();
    let second = client.read();
    assert!(
        is_success(&first) && second == Read1::Packet(0xd0, vec![]),
        "conformance-assert: connack-first ({first:02x?} then {second:02x?})"
    );
}

#[test]
fn a_subscribe_is_answered_with_a_suback() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"suback-answer");
    client.send(&subscribe_request(V5, 0x0102, b"sa/t", 1));
    let read = client.read();
    assert!(
        matches!(&read, Read1::Packet(0x90, body) if body[..2] == [1, 2]),
        "conformance-assert: suback-sent ({read:02x?})"
    );
}

#[test]
fn a_session_with_an_expiry_is_kept_after_its_connection_closes() {
    let broker = Broker::start();
    let (mut first, present) = session(&broker, 0x02, b"kept-client");
    assert!(!present, "conformance-guard: fresh-session");
    subscribe(&mut first, V5, 1, b"ke/t", 1, 1);
    // The network connection closes without DISCONNECT.
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let mut publisher = connected(&broker, V5, b"kept-publisher");
    publish_acknowledged(&mut publisher, V5, 7, b"ke/t", &[], b"kept");
    let (mut second, present) = session(&broker, 0x00, b"kept-client");
    let delivered = subscribe_resumed(&mut second, V5, b"ke/marker", b"ke/t", b"kept")
        || delivered_within_markers(
            &mut second,
            &mut publisher,
            V5,
            b"ke/marker",
            b"ke/t",
            b"kept",
        );
    assert!(
        present && delivered,
        "conformance-assert: session-stored-after-close (Session Present {present}, stored message delivered {delivered})"
    );
}

#[test]
fn a_message_is_added_to_an_offline_matching_session() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"offline-client");
    subscribe(&mut first, V5, 1, b"of/t", 1, 1);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"offline-publisher");
    publish_acknowledged(&mut publisher, V5, 4, b"of/t", &[], b"owed");
    let (mut second, present) = session(&broker, 0x00, b"offline-client");
    assert!(present, "conformance-guard: resumed");
    let delivered = subscribe_resumed(&mut second, V5, b"of/marker", b"of/t", b"owed")
        || delivered_within_markers(
            &mut second,
            &mut publisher,
            V5,
            b"of/marker",
            b"of/t",
            b"owed",
        );
    assert!(
        delivered,
        "conformance-assert: offline-session-gets-message"
    );
}

#[test]
fn a_copy_whose_message_expiry_passed_offline_is_not_delivered() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"expiry-client");
    subscribe(&mut first, V5, 1, b"mx/t", 1, 1);
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let mut publisher = connected(&broker, V5, b"expiry-publisher");
    // Message Expiry Interval 1 s, then 600 s.
    publish_acknowledged(
        &mut publisher,
        V5,
        1,
        b"mx/t",
        &[0x02, 0, 0, 0, 1],
        b"short",
    );
    publish_acknowledged(
        &mut publisher,
        V5,
        2,
        b"mx/t",
        &[0x02, 0, 0, 0x02, 0x58],
        b"long",
    );
    std::thread::sleep(Duration::from_millis(2500));
    let (mut second, present) = session(&broker, 0x00, b"expiry-client");
    assert!(present, "conformance-guard: session-resumed");
    let read = forwarded(&mut second, V5);
    // The expired copy is neither first nor later: forty markers on the
    // same topic, and no "short" among what comes before them.
    let later = read.payload != b"long"
        || delivered_within_markers(&mut second, &mut publisher, V5, b"mx/t", b"mx/t", b"short");
    assert!(
        read.payload == b"long" && !later,
        "conformance-assert: expired-copy-deleted (first delivery {:?}, short read later: {later})",
        String::from_utf8_lossy(&read.payload)
    );
}

/// MQTT-3.3.2-6: a copy held 2.2 s for an offline session, published with
/// a Message Expiry Interval of 600 s, is delivered with the interval
/// minus the time it waited: at least 590, and at most 598, so that a
/// fixed decrement of one second is refused.
#[test]
fn a_held_copy_is_delivered_with_its_remaining_message_expiry() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"remaining-client");
    subscribe(&mut first, V5, 1, b"rx/t", 1, 1);
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let mut publisher = connected(&broker, V5, b"remaining-publisher");
    publish_acknowledged(
        &mut publisher,
        V5,
        1,
        b"rx/t",
        &[0x02, 0, 0, 0x02, 0x58],
        b"waited",
    );
    std::thread::sleep(Duration::from_millis(2200));
    let (mut second, present) = session(&broker, 0x00, b"remaining-client");
    assert!(present, "conformance-guard: session-resumed");
    let read = forwarded(&mut second, V5);
    assert!(read.payload == b"waited", "conformance-guard: delivered");
    let interval = read
        .properties
        .iter()
        .find(|(id, _)| *id == 0x02)
        .map(|(_, value)| u32::from_be_bytes([value[0], value[1], value[2], value[3]]));
    assert!(
        interval.is_some_and(|seconds| (590..=598).contains(&seconds)),
        "conformance-assert: message-expiry-decremented (sent {interval:?} after 2.2 s of a 600 s interval)"
    );
}

#[test]
fn a_legacy_clean_session_0_resumes_the_stored_session() {
    let broker = Broker::start();
    let legacy = |broker: &Broker| {
        let mut client = Client::open(broker);
        client.send(&packet(
            0x10,
            &connect_body(V311, 0x00, b"legacy-kept", &[]),
        ));
        let read = client.read();
        assert!(
            is_success(&read),
            "conformance-guard: connected ({read:02x?})"
        );
        let Read1::Packet(_, body) = read else {
            unreachable!()
        };
        (client, body[0] & 1 == 1)
    };
    let (mut first, _) = legacy(&broker);
    subscribe(&mut first, V311, 1, b"lk/t", 1, 1);
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    // The publisher is MQTT 5: the 3.1.1 mutants leave it alone.
    let mut publisher = connected(&broker, V5, b"legacy-kept-publisher");
    publish_acknowledged(&mut publisher, V5, 3, b"lk/t", &[], b"kept");
    let (mut second, present) = legacy(&broker);
    let delivered = subscribe_resumed(&mut second, V311, b"lk/marker", b"lk/t", b"kept")
        || delivered_within_markers(
            &mut second,
            &mut publisher,
            V311,
            b"lk/marker",
            b"lk/t",
            b"kept",
        );
    assert!(
        present && delivered,
        "conformance-assert: legacy-session-resumed (Session Present {present}, stored message delivered {delivered})"
    );
}

/// The broker under test. `MQTTIUMD_TEST_BROKER_ARGS` (whitespace-separated)
/// is put first on its command line, so that the same suite runs in another
/// configuration, such as the single-owner mode (`--io-threads 0`).
fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}
