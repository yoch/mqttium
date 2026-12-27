//! Forwarding read on the wire (slice 4 of lot 13), at level 5 and at
//! level 4: the Topic Name, the Payload Format Indicator, the Content Type
//! and the RETAIN flag of a forwarded PUBLISH, and the broker's answers to
//! a client's PUBLISH and PINGREQ.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. An absence is never inferred from a silent
//! read: a packet that must not come is checked against a later positive
//! marker (a PINGRESP, a SUBACK).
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
            "mqttiumd-forwarding-wire-{}-{}",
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

/// A SUBSCRIBE of each (filter, options byte), answered by a SUBACK
/// granting QoS 1 to each.
fn subscribe(client: &mut Client, level: u8, filters: &[(&[u8], u8)]) {
    let mut body = 1u16.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for (filter, options) in filters {
        bytes_field(filter, &mut body);
        body.push(*options);
    }
    client.send(&packet(0x82, &body));
    let mut expected = 1u16.to_be_bytes().to_vec();
    if level == V5 {
        expected.push(0);
    }
    expected.extend(std::iter::repeat_n(1, filters.len()));
    assert_eq!(
        client.read(),
        Read1::Packet(0x90, expected),
        "conformance-guard: subscribed"
    );
}

/// Publishes at QoS 1 with these properties (level 5) and retain flag,
/// and reads the PUBACK.
fn publish(
    client: &mut Client,
    level: u8,
    packet_id: u16,
    topic: &[u8],
    retain: bool,
    properties: &[u8],
) {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        varint(properties.len(), &mut body);
        body.extend_from_slice(properties);
    }
    body.extend_from_slice(b"payload");
    client.send(&packet(0x32 | u8::from(retain), &body));
    match client.read() {
        Read1::Packet(0x40, ack) if ack[..2] == packet_id.to_be_bytes() => {}
        other => panic!("conformance-guard: publisher-puback ({other:02x?})"),
    }
}

/// A PUBLISH as the subscriber reads it.
#[derive(Debug)]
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

/// Reads one PUBLISH (acknowledging it at QoS 1) with an independent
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
    if let Some(id) = read.packet_id {
        client.send(&packet(0x40, &id.to_be_bytes()));
    }
    read
}

/// Whether `topic` matches the Topic Filter `filter` (+ and # only).
fn matches_filter(filter: &[u8], topic: &[u8]) -> bool {
    let (mut f, mut t) = (filter.split(|&b| b == b'/'), topic.split(|&b| b == b'/'));
    loop {
        match (f.next(), t.next()) {
            (Some(b"#"), _) => return true,
            (Some(b"+"), Some(_)) => {}
            (Some(level), Some(name)) if level == name => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn topic_unchanged(level: u8) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bool) {
    let broker = Broker::start();
    let mut sub_f = connected(&broker, level, b"topic-sub-f");
    subscribe(&mut sub_f, level, &[(b"f/+/x", 1)]);
    let mut sub_g = connected(&broker, level, b"topic-sub-g");
    subscribe(&mut sub_g, level, &[(b"g/+/x", 1)]);
    let mut publisher = connected(&broker, level, b"topic-pub");
    // Interleave non-matching publications with publications matching each
    // disjoint filter, ending with matching markers for both subscribers.
    publish(&mut publisher, level, 1, b"h/miss/x", false, &[]);
    publish(&mut publisher, level, 2, b"f/abc/x", false, &[]);
    publish(&mut publisher, level, 3, b"g/def/x", false, &[]);
    publish(&mut publisher, level, 4, b"h/other/x", false, &[]);
    publish(&mut publisher, level, 5, b"f/end/x", false, &[]);
    publish(&mut publisher, level, 6, b"g/end/x", false, &[]);
    let read_two = |sub: &mut Client| -> Vec<Vec<u8>> {
        (0..2)
            .map(|_| {
                let read = forwarded(sub, level);
                assert_eq!(
                    read.payload, b"payload",
                    "conformance-guard: forwarded-payload"
                );
                read.topic
            })
            .collect()
    };
    let f_topics = read_two(&mut sub_f);
    let g_topics = read_two(&mut sub_g);
    let all_matched = f_topics.iter().all(|t| matches_filter(b"f/+/x", t))
        && g_topics.iter().all(|t| matches_filter(b"g/+/x", t));
    (f_topics, g_topics, all_matched)
}

#[test]
fn a_forwarded_topic_name_is_the_published_one() {
    let (f_topics, g_topics, matched) = topic_unchanged(V5);
    assert!(
        f_topics == [b"f/abc/x".to_vec(), b"f/end/x".to_vec()]
            && g_topics == [b"g/def/x".to_vec(), b"g/end/x".to_vec()]
            && matched,
        "conformance-assert: forwarded-topic-matches (f={f_topics:?}, g={g_topics:?})"
    );
}

#[test]
fn a_legacy_forwarded_topic_name_is_the_published_one() {
    let (f_topics, g_topics, matched) = topic_unchanged(V311);
    assert!(
        f_topics == [b"f/abc/x".to_vec(), b"f/end/x".to_vec()]
            && g_topics == [b"g/def/x".to_vec(), b"g/end/x".to_vec()]
            && matched,
        "conformance-assert: legacy-forwarded-topic-matches (f={f_topics:?}, g={g_topics:?})"
    );
}

/// The properties a live subscriber receives for a publication carrying
/// `properties`.
fn forwarded_properties(properties: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"props-sub");
    subscribe(&mut subscriber, V5, &[(b"p/t", 1)]);
    let mut publisher = connected(&broker, V5, b"props-pub");
    publish(&mut publisher, V5, 4, b"p/t", false, properties);
    let read = forwarded(&mut subscriber, V5);
    assert!(
        read.topic == b"p/t" && read.first & 1 == 0,
        "conformance-guard: live-delivery ({read:02x?})"
    );
    read.properties
}

/// A connection with Clean Start `clean` and Session Expiry 300 s.
fn session_connected(broker: &Broker, client_id: &[u8], clean: bool) -> (Client, Read1) {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[V5, if clean { 0x02 } else { 0x00 }]);
    body.extend_from_slice(&60u16.to_be_bytes());
    body.extend_from_slice(&[5, 0x11, 0, 0, 1, 0x2c]);
    bytes_field(client_id, &mut body);
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &body));
    let connack = client.read();
    (client, connack)
}

/// (identifier, value bytes) of each property of a PUBLISH, in order.
type Properties = Vec<(u8, Vec<u8>)>;

/// The properties each subscriber receives for one retained publication
/// carrying `properties`, on every path a delivery takes: a live
/// subscriber, a later subscriber's retained replay, and a stored session's
/// offline queue read on its resumption.
fn forwarded_on_every_path(properties: &[u8]) -> Vec<(&'static str, Properties)> {
    let broker = Broker::start();
    let mut live = connected(&broker, V5, b"paths-live");
    subscribe(&mut live, V5, &[(b"p/t", 1)]);
    let (mut offline, connack) = session_connected(&broker, b"paths-offline", true);
    assert!(
        is_success(&connack),
        "conformance-guard: offline-connected ({connack:02x?})"
    );
    subscribe(&mut offline, V5, &[(b"p/t", 1)]);
    offline.send(&[0xe0, 0]);
    assert_eq!(
        offline.read(),
        Read1::Closed,
        "conformance-guard: offline-disconnected"
    );
    let mut publisher = connected(&broker, V5, b"paths-pub");
    publish(&mut publisher, V5, 4, b"p/t", true, properties);
    let mut paths = Vec::new();
    let read = forwarded(&mut live, V5);
    assert!(
        read.topic == b"p/t" && read.first & 1 == 0,
        "conformance-guard: live-delivery ({read:02x?})"
    );
    paths.push(("live", read.properties));
    let mut late = connected(&broker, V5, b"paths-late");
    subscribe(&mut late, V5, &[(b"p/t", 1)]);
    let read = forwarded(&mut late, V5);
    assert!(
        read.topic == b"p/t" && read.first & 1 == 1,
        "conformance-guard: retained-replay ({read:02x?})"
    );
    paths.push(("retained", read.properties));
    let (mut resumed, connack) = session_connected(&broker, b"paths-offline", false);
    assert!(
        matches!(&connack, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [1, 0]),
        "conformance-guard: offline-resumed ({connack:02x?})"
    );
    let read = forwarded(&mut resumed, V5);
    assert!(
        read.topic == b"p/t",
        "conformance-guard: queued-delivery ({read:02x?})"
    );
    paths.push(("queued", read.properties));
    paths
}

#[test]
fn a_payload_format_indicator_of_zero_is_forwarded_unaltered() {
    for expected in [0u8, 1u8] {
        let prop = [0x01, expected];
        let properties = forwarded_properties(&prop);
        let pfi: Vec<_> = properties.iter().filter(|(id, _)| *id == 0x01).collect();
        assert!(
            pfi.len() == 1 && pfi[0].1 == [expected],
            "conformance-assert: pfi-zero-forwarded (expected {expected}: {properties:02x?})"
        );
        for (path, properties) in forwarded_on_every_path(&prop) {
            let pfi: Vec<_> = properties.iter().filter(|(id, _)| *id == 0x01).collect();
            assert!(
                pfi.len() == 1 && pfi[0].1 == [expected],
                "conformance-assert: pfi-zero-forwarded (expected {expected}, {path}: {properties:02x?})"
            );
        }
    }
}

#[test]
fn a_content_type_is_forwarded_unaltered_to_a_live_subscriber() {
    let mut sent = vec![0x03];
    bytes_field(b"text/plain; charset=utf-8", &mut sent);
    let properties = forwarded_properties(&sent);
    let content: Vec<_> = properties.iter().filter(|(id, _)| *id == 0x03).collect();
    assert!(
        content.len() == 1 && content[0].1 == sent[1..],
        "conformance-assert: content-type-forwarded ({properties:02x?})"
    );
    // "To all subscribers receiving the Application Message": the retained
    // replay and the offline queue keep it too.
    for (path, properties) in forwarded_on_every_path(&sent) {
        let content: Vec<_> = properties.iter().filter(|(id, _)| *id == 0x03).collect();
        assert!(
            content.len() == 1 && content[0].1 == sent[1..],
            "conformance-assert: content-type-forwarded ({path}: {properties:02x?})"
        );
    }
}

#[test]
fn retain_as_published_decides_the_forwarded_retain_flag() {
    // A session that ends with its connection has its messages in memory, one
    // that is kept has them in the store.
    for session in [&[][..], &[0x11, 0, 0, 1, 44]] {
        let broker = Broker::start();
        let mut subscriber = Client::open(&broker);
        let mut connect = connect_body(V5, 0x02, b"rap-sub", &[]);
        // Its properties, none until here, follow the ten bytes of the start.
        connect.splice(10..11, [&[session.len() as u8], session].concat());
        subscriber.send(&packet(0x10, &connect));
        assert!(
            is_success(&subscriber.read()),
            "conformance-guard: connected"
        );
        // QoS 1, Retain As Published 0 on rap/0 and 1 on rap/1.
        subscribe(&mut subscriber, V5, &[(b"rap/0", 0x01), (b"rap/1", 0x09)]);
        let mut publisher = connected(&broker, V5, b"rap-pub");
        publish(&mut publisher, V5, 5, b"rap/0", true, &[]);
        publish(&mut publisher, V5, 6, b"rap/0", false, &[]);
        publish(&mut publisher, V5, 7, b"rap/1", true, &[]);
        publish(&mut publisher, V5, 8, b"rap/1", false, &[]);
        let reads: Vec<_> = (0..4).map(|_| forwarded(&mut subscriber, V5)).collect();
        let retain = |topic: &[u8]| -> Vec<bool> {
            reads
                .iter()
                .filter(|read| read.topic == topic)
                .map(|read| read.first & 1 == 1)
                .collect()
        };
        assert_eq!(
            retain(b"rap/0"),
            [false, false],
            "conformance-assert: rap0-retain-cleared ({reads:02x?})"
        );
        assert_eq!(
            retain(b"rap/1"),
            [true, false],
            "conformance-assert: rap1-retain-as-published ({reads:02x?})"
        );
    }
}

#[test]
fn legacy_publish_acknowledgements_follow_the_qos() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"legacy-acks");
    let mut body = Vec::new();
    bytes_field(b"a/q", &mut body);
    let at_most_once = packet(0x30, &[&body[..], b"q0"].concat());
    let at_least_once = packet(0x32, &[&body[..], &[0, 1], b"q1"].concat());
    let exactly_once = packet(0x34, &[&body[..], &[0, 2], b"q2"].concat());
    // QoS 0 then PINGREQ: the PINGRESP is the first answer (no ack).
    client.send(&at_most_once);
    client.send(&[0xc0, 0]);
    let mut answers = vec![client.read()];
    client.send(&at_least_once);
    answers.push(client.read());
    client.send(&exactly_once);
    answers.push(client.read());
    assert_eq!(
        answers,
        [
            Read1::Packet(0xd0, vec![]),
            Read1::Packet(0x40, vec![0, 1]),
            Read1::Packet(0x50, vec![0, 2]),
        ],
        "conformance-assert: legacy-qos-acks"
    );
    client.send(&[0x62, 2, 0, 2]);
    assert_eq!(
        client.read(),
        Read1::Packet(0x70, vec![0, 2]),
        "the PUBCOMP"
    );
}

#[test]
fn a_legacy_pingreq_is_answered_by_pingresp() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"legacy-ping");
    let mut body = 8u16.to_be_bytes().to_vec();
    bytes_field(b"ping/t", &mut body);
    body.push(0);
    // PINGREQ, then a SUBSCRIBE as the later positive marker.
    client.send(&[&[0xc0, 0][..], &packet(0x82, &body)].concat());
    let first = client.read();
    assert_eq!(
        first,
        Read1::Packet(0xd0, vec![]),
        "conformance-assert: legacy-pingresp"
    );
    assert_eq!(
        client.read(),
        Read1::Packet(0x90, vec![0, 8, 0]),
        "the SUBACK"
    );
}

#[test]
fn a_pingreq_is_answered_by_pingresp() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"ping");
    let mut body = 8u16.to_be_bytes().to_vec();
    body.push(0);
    bytes_field(b"ping/t", &mut body);
    body.push(0);
    // PINGREQ, then a SUBSCRIBE as the later positive marker.
    client.send(&[&[0xc0, 0][..], &packet(0x82, &body)].concat());
    let first = client.read();
    assert_eq!(
        first,
        Read1::Packet(0xd0, vec![]),
        "conformance-assert: pingresp"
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
