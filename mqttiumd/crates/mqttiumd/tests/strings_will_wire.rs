//! Topic strings, packet identifiers and Wills read on the wire (slice 4
//! of lot 13): no normalization in matching, a BOM kept, Packet Identifier
//! 0 and a malformed PINGREQ at level 4, and the Will after a lost
//! connection and after a level-4 DISCONNECT.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. An absence is never inferred from a silent
//! read: what must not come is read up to a fence publication, and an
//! asynchronous Will is awaited over rounds of fresh marker publications.
#![cfg(target_os = "linux")]

use mqttiumd_store_api::DurableStore as _;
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
        Self::start_with(&[])
    }

    fn start_with(extra: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-strings-will-wire-{}-{}",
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
        command.args(extra);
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

    /// Whether the broker closes the connection within `limit`, observed
    /// passively (nothing is sent): end of stream or a reset. A packet, or
    /// silence until `limit`, leaves it open.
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

/// Publishes and completes the publisher's side (QoS 1 or 2).
fn publish(
    client: &mut Client,
    level: u8,
    packet_id: u16,
    topic: &[u8],
    qos: u8,
    retain: bool,
    payload: &[u8],
) {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(payload);
    client.send(&packet(0x30 | (qos << 1) | u8::from(retain), &body));
    let id = packet_id.to_be_bytes();
    match (qos, client.read()) {
        (1, Read1::Packet(0x40, ack)) if ack[..2] == id => {}
        (2, Read1::Packet(0x50, ack)) if ack[..2] == id => {
            client.send(&packet(0x62, &id));
            assert!(
                matches!(client.read(), Read1::Packet(0x70, ack) if ack[..2] == id),
                "conformance-guard: publisher-pubcomp"
            );
        }
        (_, other) => panic!("conformance-guard: publisher-ack ({other:02x?})"),
    }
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

/// The PUBLISH topics `subscriber` reads up to the fence message on
/// `fence` (which it is subscribed to), payloads included.
fn read_to_fence(subscriber: &mut Client, level: u8, fence: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut seen = Vec::new();
    loop {
        let read = forwarded(subscriber, level);
        if read.topic == fence {
            return seen;
        }
        seen.push((read.topic, read.payload));
        assert!(seen.len() <= 8, "conformance-guard: bounded ({seen:02x?})");
    }
}

/// One subscriber of each of two spellings of a topic, then a publication
/// of each spelling whose payload is the spelling itself: what each
/// subscriber reads up to a fence. A broker that rewrites neither spelling
/// into the other delivers each to its own subscriber only.
fn delivered_by_spelling(level: u8, spellings: [&[u8]; 2]) -> [Vec<(Vec<u8>, Vec<u8>)>; 2] {
    let broker = Broker::start();
    let subscribers = [(b"spelling-a", spellings[0]), (b"spelling-b", spellings[1])].map(
        |(client_id, filter)| {
            let mut subscriber = connected(&broker, level, client_id);
            subscribe(&mut subscriber, level, 1, filter, 1, 1);
            subscribe(&mut subscriber, level, 2, b"s/fence", 1, 1);
            subscriber
        },
    );
    let mut publisher = connected(&broker, level, b"spelling-publisher");
    for (packet_id, spelling) in (1..).zip(spellings) {
        publish(
            &mut publisher,
            level,
            packet_id,
            spelling,
            1,
            false,
            spelling,
        );
    }
    publish(&mut publisher, level, 3, b"s/fence", 1, false, b"fence");
    subscribers.map(|mut subscriber| read_to_fence(&mut subscriber, level, b"s/fence"))
}

/// What the subscriber of `spelling` reads when it alone matches it.
fn alone(spelling: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![(spelling.to_vec(), spelling.to_vec())]
}

/// `n/` then U+00E9, and `n/` then e and U+0301: canonically equivalent,
/// different bytes; plus U+0378 (unassigned) beside literal U+FFFD to exclude
/// replacement of unrecognized characters.
const NO_NORM_SPELLINGS: [[&[u8]; 2]; 2] = [
    [b"n/\xc3\xa9", b"n/e\xcc\x81"],
    [b"n/\xcd\xb8", b"n/\xef\xbf\xbd"],
];

/// U+FEFF before the first level and inside a level, each beside the same
/// topic without it.
const BOM_SPELLINGS: [[&[u8]; 2]; 2] = [[b"\xef\xbb\xbfb/t", b"b/t"], [b"b/\xef\xbb\xbft", b"b/t"]];

#[test]
fn matching_does_not_normalize_a_topic_name() {
    for spellings in NO_NORM_SPELLINGS {
        let seen = delivered_by_spelling(V5, spellings);
        assert_eq!(
            seen,
            spellings.map(alone),
            "conformance-assert: no-normalization ({spellings:02x?})"
        );
    }
}

#[test]
fn legacy_matching_does_not_normalize_a_topic_name() {
    for spellings in NO_NORM_SPELLINGS {
        let seen = delivered_by_spelling(V311, spellings);
        assert_eq!(
            seen,
            spellings.map(alone),
            "conformance-assert: legacy-no-normalization ({spellings:02x?})"
        );
    }
}

#[test]
fn a_legacy_leading_bom_is_kept() {
    for spellings in BOM_SPELLINGS {
        let seen = delivered_by_spelling(V311, spellings);
        assert_eq!(
            seen,
            spellings.map(alone),
            "conformance-assert: bom-kept ({spellings:02x?})"
        );
    }
}

#[test]
fn a_legacy_packet_identifier_0_is_closed() {
    let mut subscribe = 0u16.to_be_bytes().to_vec();
    bytes_field(b"z/t", &mut subscribe);
    subscribe.push(1);
    let mut unsubscribe = 0u16.to_be_bytes().to_vec();
    bytes_field(b"z/t", &mut unsubscribe);
    let mut publish = Vec::new();
    bytes_field(b"z/t", &mut publish);
    publish.extend_from_slice(&[0, 0]);
    publish.extend_from_slice(b"zero");
    // A close as the first read: no SUBACK, UNSUBACK, PUBACK or PUBREC.
    for (name, bytes) in [
        ("SUBSCRIBE", packet(0x82, &subscribe)),
        ("UNSUBSCRIBE", packet(0xa2, &unsubscribe)),
        ("QoS 1 PUBLISH", packet(0x32, &publish)),
        ("QoS 2 PUBLISH", packet(0x34, &publish)),
    ] {
        let broker = Broker::start();
        let mut client = connected(&broker, V311, b"zero-id");
        client.send(&bytes);
        let read = client.read();
        assert_eq!(
            read,
            Read1::Closed,
            "conformance-assert: packet-id-zero-closed ({name})"
        );
    }
}

#[test]
fn a_legacy_protocol_violation_closes_the_connection() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"violation");
    client.send(&[0xc0, 0]);
    assert_eq!(
        client.read(),
        Read1::Packet(0xd0, vec![]),
        "conformance-guard: valid-pingreq"
    );
    // A PINGREQ with a body.
    client.send(&[0xc0, 1, 0]);
    assert_eq!(
        client.read(),
        Read1::Closed,
        "conformance-assert: violation-closed"
    );
}

/// A CONNECT at `level` with a QoS 1 Will on `topic`.
fn will_connect(level: u8, client_id: &[u8], topic: &[u8]) -> Vec<u8> {
    will_connect_flags(level, 0x02, client_id, topic)
}

/// An MQTT 5 CONNECT of `client_id` with Session Expiry Interval 60 s, the
/// Clean Start bit of `clean` (0x02 or 0), and a Will of "gone" on `w/t`
/// when `with_will`.
fn v5_session_connect(client_id: &[u8], clean: u8, with_will: bool) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(V5);
    body.push(clean | if with_will { 0x04 | 0x08 } else { 0 });
    body.extend_from_slice(&60u16.to_be_bytes());
    body.extend_from_slice(&[5, 0x11, 0, 0, 0, 60]);
    bytes_field(client_id, &mut body);
    if with_will {
        body.push(0);
        bytes_field(b"w/t", &mut body);
        bytes_field(b"gone", &mut body);
    }
    packet(0x10, &body)
}

/// As `will_connect`, with the session bits `session` (0x02 CleanSession
/// or Clean Start, 0 to keep a 3.1.1 session).
fn will_connect_flags(level: u8, session: u8, client_id: &[u8], topic: &[u8]) -> Vec<u8> {
    let mut tail = Vec::new();
    if level == V5 {
        tail.push(0);
    }
    bytes_field(topic, &mut tail);
    bytes_field(b"gone", &mut tail);
    packet(
        0x10,
        &connect_body(level, session | 0x04 | 0x08, client_id, &tail),
    )
}

/// A 3.1.1 connection of `client_id` with CleanSession 0 and no Will,
/// resuming the session, then lost without DISCONNECT: a Will still held
/// in the session would be published by this loss. Returns its CONNACK,
/// which the caller checks (Session Present 1) after its own assertion.
fn resume_without_will_then_lose(broker: &Broker, client_id: &[u8]) -> Read1 {
    let mut again = Client::open(broker);
    again.send(&packet(0x10, &connect_body(V311, 0x00, client_id, &[])));
    let read = again.read();
    drop(again);
    read
}

/// The guard on what `resume_without_will_then_lose` read.
fn resumed(read: &Read1) {
    assert!(
        matches!(read, Read1::Packet(0x20, body) if body[..] == [1, 0]),
        "conformance-guard: resumed-without-will ({read:02x?})"
    );
}

/// The Wills of `client_id` in the running broker's store, one at most, read
/// until there are `want` of them or 2 s have passed: the last count. A Will is
/// published from what the store has of it, so a session's Will is held exactly
/// while one is stored.
///
/// The Wills are read themselves, not through the check of the whole store,
/// which refuses it for a Will left where none may be: that Will is what the
/// callers look for. A store that cannot be read is no count at all, and stops
/// the test at a guard.
fn stored_wills(broker: &Broker, client_id: &[u8], want: usize) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let store = broker.dir.join("store.sqlite");
    loop {
        let count = mqttiumd_store_volatile::LogStore::inspect_with(&store, |store| {
            let will = store.read_will_of(client_id)?;
            Ok(usize::from(will.is_some()))
        });
        if matches!(count, Ok(count) if count == want) || std::time::Instant::now() >= deadline {
            return count
                .unwrap_or_else(|error| panic!("conformance-guard: wills-readable ({error:?})"));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Up to 40 rounds of a fresh marker on `topic`, 50 ms apart; returns the
/// payloads `subscriber` read, stopping early once a "gone" is read.
fn rounds(
    subscriber: &mut Client,
    publisher: &mut Client,
    level: u8,
    topic: &[u8],
) -> Vec<Vec<u8>> {
    rounds_with_topics(subscriber, publisher, level, topic)
        .into_iter()
        .map(|(_, payload)| payload)
        .collect()
}

/// As `rounds`, with the topic of each delivery read.
fn rounds_with_topics(
    subscriber: &mut Client,
    publisher: &mut Client,
    level: u8,
    topic: &[u8],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut reads: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for round in 0..40u16 {
        publish(publisher, level, 100 + round, topic, 1, false, b"marker");
        loop {
            let read = forwarded(subscriber, level);
            let marker = read.payload == b"marker";
            reads.push((read.topic, read.payload));
            if marker {
                break;
            }
        }
        if reads.iter().any(|(_, p)| p == b"gone") {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    reads
}

/// MQTT-3.1.2-10, the "once it has been published" half: a Will is
/// published when its connection is lost, then forty more marker rounds
/// read no second copy: the Will was removed with its publication.
fn will_published_once(level: u8, client_id: &[u8]) -> (Vec<Vec<u8>>, usize, usize, Read1) {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"once-subscriber");
    subscribe(&mut subscriber, level, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, level, b"once-marker");
    let mut will = Client::open(&broker);
    // A 3.1.1 Will client keeps its session (CleanSession 0), so that a
    // published Will left in the session could be published again.
    // At level 5 the session outlives the connection (Session Expiry
    // 60 s) for the same reason.
    if level == V311 {
        will.send(&will_connect_flags(level, 0x00, client_id, b"w/t"));
    } else {
        will.send(&v5_session_connect(client_id, 0x02, true));
    }
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    drop(will);
    let first = rounds(&mut subscriber, &mut publisher, level, b"w/t");
    assert!(
        first.iter().any(|p| p == b"gone"),
        "conformance-guard: will-published ({} markers, no Will)",
        first.len()
    );
    // The published Will is gone from the surviving session, before the
    // resumption.
    let kept = stored_wills(&broker, client_id, 0);
    // The same ClientId resumes its session without a Will and is lost: a
    // published Will kept in the session would be published again.
    let resumption = if level == V311 {
        resume_without_will_then_lose(&broker, client_id)
    } else {
        let mut again = Client::open(&broker);
        again.send(&v5_session_connect(client_id, 0x00, false));
        let read = again.read();
        drop(again);
        read
    };
    // Forty marker rounds; the first Will read after the publication
    // decides, so the reading stops there: a broker that keeps a published
    // Will may publish it again and again, and a subscriber flooded by
    // those copies would otherwise wait on a marker behind them (the race
    // that made this witness stop at a read guard under its mutant).
    let mut after = Vec::new();
    'rounds: for round in 0..40u16 {
        publish(
            &mut publisher,
            level,
            200 + round,
            b"w/t",
            1,
            false,
            b"marker",
        );
        loop {
            let read = forwarded(&mut subscriber, level);
            let marker = read.payload == b"marker";
            let will = read.payload == b"gone";
            after.push(read.payload);
            if will {
                break 'rounds;
            }
            if marker {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // Every Will publication read, in the first rounds and after: exactly
    // one is allowed (a second before the deletion is a second publication).
    let wills = first
        .iter()
        .chain(after.iter())
        .filter(|payload| *payload == b"gone")
        .count();
    (after, kept, wills, resumption)
}

#[test]
fn a_published_will_is_removed() {
    let (after, kept, wills, resumption) = will_published_once(V5, b"once-will");
    assert!(
        wills == 1 && kept == 0 && after.iter().all(|p| p == b"marker"),
        "conformance-assert: will-removed-once-published ({wills} Will publications in all; {kept} Will stored after the publication; {} read, {} Will)",
        after.len(),
        after.iter().filter(|p| *p == b"gone").count()
    );
    assert!(
        matches!(&resumption, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [1, 0]),
        "conformance-guard: resumed-without-will ({resumption:02x?})"
    );
}

#[test]
fn a_published_legacy_will_is_removed() {
    let (after, kept, wills, resumption) = will_published_once(V311, b"once-legacy-will");
    assert!(
        wills == 1 && kept == 0 && after.iter().all(|p| p == b"marker"),
        "conformance-assert: legacy-will-removed-once-published ({wills} Will publications in all; {kept} Will stored after the publication; {} read, {} Will)",
        after.len(),
        after.iter().filter(|p| *p == b"gone").count()
    );
    resumed(&resumption);
}

#[test]
fn a_will_is_published_when_the_connection_is_lost() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"will-subscriber");
    subscribe(&mut subscriber, V5, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"will-marker");
    let mut will = Client::open(&broker);
    will.send(&will_connect(V5, b"will-lost", b"w/t"));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    // While the connection lives, nothing: a Will published at CONNECT
    // would be read here.
    let connected_rounds = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    assert!(
        connected_rounds.len() == 40 && connected_rounds.iter().all(|p| p == b"marker"),
        "conformance-assert: will-published-after-loss (a Will while connected: {connected_rounds:?})"
    );
    drop(will);
    let payloads = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    assert!(
        payloads.iter().any(|p| p == b"gone"),
        "conformance-assert: will-published-after-loss ({} markers, no Will)",
        payloads.len()
    );
}

#[test]
fn a_legacy_disconnect_discards_the_will() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"will-subscriber");
    subscribe(&mut subscriber, V311, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, V311, b"will-marker");
    // The Will client keeps its session (CleanSession 0): a Will kept in
    // it after the DISCONNECT would be published by a later loss.
    let mut will = Client::open(&broker);
    will.send(&will_connect_flags(V311, 0x00, b"will-normal", b"w/t"));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    assert!(
        stored_wills(&broker, b"will-normal", 1) == 1,
        "conformance-guard: will-stored-while-connected"
    );
    will.send(&[0xe0, 0]);
    assert_eq!(
        will.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let payloads = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    // The surviving session holds no Will any more, before any reconnect.
    let dormant = stored_wills(&broker, b"will-normal", 0);
    // The same ClientId resumes its session without a Will and is lost.
    let resumption = resume_without_will_then_lose(&broker, b"will-normal");
    let later = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    assert!(
        dormant == 0
            && payloads.len() == 40
            && payloads.iter().all(|p| p == b"marker")
            && later.len() == 40
            && later.iter().all(|p| p == b"marker"),
        "conformance-assert: will-discarded ({dormant} Will stored after the DISCONNECT; after the DISCONNECT {payloads:?}; after the resumed session's loss {later:?})"
    );
    resumed(&resumption);
}

#[test]
fn a_disconnect_0x00_discards_the_will() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"will-subscriber");
    subscribe(&mut subscriber, V5, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"will-marker");
    // The Will client's session outlives the connection (Session Expiry
    // Interval 60 s): a Will kept in it after the DISCONNECT would be
    // published by a later loss.
    let mut will = Client::open(&broker);
    will.send(&v5_session_connect(b"will-normal", 0x02, true));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    assert!(
        stored_wills(&broker, b"will-normal", 1) == 1,
        "conformance-guard: will-stored-while-connected"
    );
    will.send(&[0xe0, 1, 0]);
    assert_eq!(
        will.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let payloads = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    // The surviving session holds no Will any more, before any reconnect.
    let dormant = stored_wills(&broker, b"will-normal", 0);
    // The same ClientID resumes its session without a Will and is lost.
    let mut again = Client::open(&broker);
    again.send(&v5_session_connect(b"will-normal", 0x00, false));
    let resumed = again.read();
    drop(again);
    let later = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    assert!(
        dormant == 0
            && payloads.len() == 40
            && payloads.iter().all(|p| p == b"marker")
            && later.len() == 40
            && later.iter().all(|p| p == b"marker"),
        "conformance-assert: will-discarded-on-normal-disconnect ({dormant} Will stored after the DISCONNECT; after the DISCONNECT {payloads:?}; after the resumed session's loss {later:?})"
    );
    assert!(
        matches!(&resumed, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [1, 0]),
        "conformance-guard: resumed-without-will ({resumed:02x?})"
    );
}

#[test]
fn the_will_is_removed_after_a_disconnect_0x00() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"will-subscriber");
    subscribe(&mut subscriber, V5, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"will-marker");
    // The session outlives the connection (Session Expiry 60 s): a Will
    // left dormant in it would be published when the same ClientID resumes
    // without a Will and is lost.
    let mut will = Client::open(&broker);
    will.send(&v5_session_connect(b"will-removed", 0x02, true));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    assert!(
        stored_wills(&broker, b"will-removed", 1) == 1,
        "conformance-guard: will-stored-while-connected"
    );
    will.send(&[0xe0, 0]);
    assert_eq!(
        will.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    // The surviving session holds no Will any more, judged first: before
    // any further traffic and before any reconnect.
    let dormant = stored_wills(&broker, b"will-removed", 0);
    assert!(
        dormant == 0,
        "conformance-assert: will-removed-after-normal-disconnect ({dormant} Will stored after the DISCONNECT)"
    );
    let payloads = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    let mut again = Client::open(&broker);
    again.send(&v5_session_connect(b"will-removed", 0x00, false));
    let resumed = again.read();
    drop(again);
    let later = rounds(&mut subscriber, &mut publisher, V5, b"w/t");
    assert!(
        dormant == 0
            && payloads.len() == 40
            && payloads.iter().all(|p| p == b"marker")
            && later.len() == 40
            && later.iter().all(|p| p == b"marker"),
        "conformance-assert: will-removed-after-normal-disconnect ({dormant} Will stored after the DISCONNECT; after the DISCONNECT {payloads:?}; after the resumed session's loss {later:?})"
    );
    assert!(
        matches!(&resumed, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [1, 0]),
        "conformance-guard: resumed-without-will ({resumed:02x?})"
    );
}

#[test]
fn a_leading_bom_is_kept() {
    for spellings in BOM_SPELLINGS {
        let seen = delivered_by_spelling(V5, spellings);
        assert_eq!(
            seen,
            spellings.map(alone),
            "conformance-assert: leading-bom-kept ({spellings:02x?})"
        );
    }
}

#[test]
fn a_will_flag_1_stores_the_will() {
    // Two clients with a Will each, on w/a and w/b: each Will is stored
    // with its own session, so the loss of one publishes that one only.
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"will-subscriber");
    subscribe(&mut subscriber, V5, 1, b"w/#", 1, 1);
    let mut publisher = connected(&broker, V5, b"will-marker");
    let mut first = Client::open(&broker);
    first.send(&will_connect(V5, b"will-stored-a", b"w/a"));
    let mut second = Client::open(&broker);
    second.send(&will_connect(V5, b"will-stored-b", b"w/b"));
    assert!(
        is_success(&first.read()) && is_success(&second.read()),
        "conformance-guard: will-connected"
    );
    let wills = |reads: &[(Vec<u8>, Vec<u8>)]| -> Vec<Vec<u8>> {
        reads
            .iter()
            .filter(|(_, payload)| payload == b"gone")
            .map(|(topic, _)| topic.clone())
            .collect()
    };
    drop(first);
    let after_first = wills(&rounds_with_topics(
        &mut subscriber,
        &mut publisher,
        V5,
        b"w/t",
    ));
    drop(second);
    let after_second = wills(&rounds_with_topics(
        &mut subscriber,
        &mut publisher,
        V5,
        b"w/t",
    ));
    assert!(
        after_first == [b"w/a".to_vec()] && after_second == [b"w/b".to_vec()],
        "conformance-assert: will-stored (Wills after the first loss {after_first:?}, after the second {after_second:?})"
    );
}

/// A Will with Will Retain 1 published after a lost connection (guard); a
/// later subscriber of its topic then reads first the retained Will, before
/// a live publication sent after its SUBACK.
fn will_retained(level: u8) -> Vec<u8> {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"will-subscriber");
    subscribe(&mut subscriber, level, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, level, b"will-marker");
    let mut will = Client::open(&broker);
    let mut tail = Vec::new();
    if level == V5 {
        tail.push(0);
    }
    bytes_field(b"w/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    will.send(&packet(
        0x10,
        &connect_body(level, 0x02 | 0x04 | 0x08 | 0x20, b"will-retained", &tail),
    ));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    drop(will);
    let payloads = rounds(&mut subscriber, &mut publisher, level, b"w/t");
    assert!(
        payloads.iter().any(|p| p == b"gone"),
        "conformance-guard: will-published ({} markers, no Will)",
        payloads.len()
    );
    let mut late = connected(&broker, level, b"late-subscriber");
    subscribe(&mut late, level, 1, b"w/t", 1, 1);
    publish(&mut publisher, level, 500, b"w/t", 1, false, b"live");
    forwarded(&mut late, level).payload
}

#[test]
fn a_will_with_will_retain_1_is_published_retained() {
    let payload = will_retained(V5);
    assert_eq!(
        payload,
        b"gone",
        "conformance-assert: will-published-retained ({:?})",
        String::from_utf8_lossy(&payload)
    );
}

#[test]
fn a_legacy_will_with_will_retain_1_is_published_retained() {
    let payload = will_retained(V311);
    assert_eq!(
        payload,
        b"gone",
        "conformance-assert: legacy-will-published-retained ({:?})",
        String::from_utf8_lossy(&payload)
    );
}

#[test]
fn the_legacy_will_is_removed_after_disconnect() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"will-subscriber");
    subscribe(&mut subscriber, V311, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, V311, b"will-marker");
    let mut will = Client::open(&broker);
    // CleanSession 0: the session outlives the DISCONNECT, so a Will left
    // dormant in it would stay stored after DISCONNECT and be published by
    // the loss of a later Will-less connection.
    will.send(&will_connect_flags(V311, 0x00, b"will-removed", b"w/t"));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    assert!(
        stored_wills(&broker, b"will-removed", 1) == 1,
        "conformance-guard: will-stored-while-connected"
    );
    will.send(&[0xe0, 0]);
    assert_eq!(
        will.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    // Inspect the persistent session's Will row immediately after DISCONNECT
    // and before any traffic or reconnect.
    let dormant = stored_wills(&broker, b"will-removed", 0);
    assert!(
        dormant == 0,
        "conformance-assert: legacy-will-removed-after-disconnect ({dormant} Will stored after the DISCONNECT)"
    );
    let payloads = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    let resumption = resume_without_will_then_lose(&broker, b"will-removed");
    let later = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    assert!(
        dormant == 0
            && payloads.len() == 40
            && payloads.iter().all(|p| p == b"marker")
            && later.len() == 40
            && later.iter().all(|p| p == b"marker"),
        "conformance-assert: legacy-will-removed-after-disconnect ({dormant} Will stored after DISCONNECT; after DISCONNECT {payloads:?}; after resumed loss {later:?})"
    );
    resumed(&resumption);
}

#[test]
fn a_legacy_will_flag_1_stores_the_will() {
    // Two connections with a Will each: both Wills are stored while their
    // connections are open, each with its own client, and the close of one
    // publishes that one only. CleanSession 1 and 0.
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"will-subscriber");
    subscribe(&mut subscriber, V311, 1, b"w/#", 1, 1);
    let mut publisher = connected(&broker, V311, b"will-marker");
    let mut first = Client::open(&broker);
    first.send(&will_connect_flags(V311, 0x02, b"will-stored-a", b"w/a"));
    let mut second = Client::open(&broker);
    second.send(&will_connect_flags(V311, 0x00, b"will-stored-b", b"w/b"));
    assert!(
        is_success(&first.read()) && is_success(&second.read()),
        "conformance-guard: will-connected"
    );
    let stored = [
        stored_wills(&broker, b"will-stored-a", 1),
        stored_wills(&broker, b"will-stored-b", 1),
    ];
    let mut published = Vec::new();
    for lost in [first, second] {
        drop(lost);
        let reads = rounds_with_topics(&mut subscriber, &mut publisher, V311, b"w/t");
        published.push(
            reads
                .into_iter()
                .filter(|(_, payload)| payload == b"gone")
                .map(|(topic, _)| topic)
                .collect::<Vec<_>>(),
        );
    }
    assert!(
        stored == [1, 1] && published == [[b"w/a".to_vec()], [b"w/b".to_vec()]],
        "conformance-assert: legacy-will-stored (stored while connected {stored:?}; published after each close {published:?})"
    );
}

#[test]
fn a_legacy_will_is_published_when_the_connection_is_closed() {
    // Closed by the client without a DISCONNECT, then by the broker, for a
    // PINGREQ with a body.
    for (label, by_broker) in [("the client", false), ("the broker", true)] {
        let broker = Broker::start();
        let mut subscriber = connected(&broker, V311, b"will-subscriber");
        subscribe(&mut subscriber, V311, 1, b"w/t", 1, 1);
        let mut publisher = connected(&broker, V311, b"will-marker");
        let mut will = Client::open(&broker);
        will.send(&will_connect(V311, b"will-closed", b"w/t"));
        assert!(
            is_success(&will.read()),
            "conformance-guard: will-connected"
        );
        // While the connection lives, nothing: a Will published at CONNECT
        // would be read here.
        let open = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
        if by_broker {
            will.send(&[0xc0, 1, 0]);
            assert_eq!(
                will.read(),
                Read1::Closed,
                "conformance-guard: closed-by-the-broker"
            );
        }
        drop(will);
        let after = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
        assert!(
            open.len() == 40
                && open.iter().all(|p| p == b"marker")
                && after.iter().any(|p| p == b"gone"),
            "conformance-assert: legacy-will-published-after-close (closed by {label}: {} read while open, {} after, the Will among them: {})",
            open.len(),
            after.len(),
            after.iter().any(|p| p == b"gone")
        );
    }
}

// -- Slice 5: Will Retain 0, no Will ------------------------------------

/// A Will with Will Retain 0 is published after a lost connection (guard);
/// a later subscriber of its topic then reads first a live publication
/// sent after its SUBACK, which follows any retained replay: the Will left
/// no retained message.
fn will_not_retained(level: u8) -> Vec<Vec<u8>> {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"will-subscriber");
    subscribe(&mut subscriber, level, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, level, b"will-marker");
    let mut will = Client::open(&broker);
    will.send(&will_connect(level, b"will-lost", b"w/t"));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    drop(will);
    let payloads = rounds(&mut subscriber, &mut publisher, level, b"w/t");
    assert!(
        payloads.iter().any(|p| p == b"gone"),
        "conformance-guard: will-published ({} markers, no Will)",
        payloads.len()
    );
    let mut late = connected(&broker, level, b"late-subscriber");
    subscribe(&mut late, level, 1, b"w/t", 1, 1);
    // Every delivery of the late subscriber up to a marker published after
    // a live one: a retained Will may come neither before nor after it.
    publish(&mut publisher, level, 500, b"w/t", 1, false, b"live");
    publish(&mut publisher, level, 501, b"w/t", 1, false, b"marker");
    let mut reads = Vec::new();
    while reads.len() < 6 {
        let payload = forwarded(&mut late, level).payload;
        let last = payload == b"marker";
        reads.push(payload);
        if last {
            break;
        }
    }
    reads
}

#[test]
fn a_will_with_will_retain_0_leaves_no_retained_message() {
    let reads = will_not_retained(V5);
    assert!(
        reads == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: will-not-retained ({:?})",
        reads
            .iter()
            .map(|payload| String::from_utf8_lossy(payload))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_legacy_will_with_will_retain_0_leaves_no_retained_message() {
    let reads = will_not_retained(V311);
    assert!(
        reads == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: legacy-will-not-retained ({:?})",
        reads
            .iter()
            .map(|payload| String::from_utf8_lossy(payload))
            .collect::<Vec<_>>()
    );
}

#[derive(Default, Debug, PartialEq, Eq)]
struct WillEventCounts {
    will_installed: usize,
    will_publish_decided: usize,
    will_admitted: usize,
    will_commit_observed: usize,
    regular_admissions: usize,
    connections_closed: usize,
}

fn will_event_counts(broker: &Broker) -> WillEventCounts {
    let text = std::fs::read_to_string(broker.dir.join("events.jsonl")).unwrap_or_default();
    let mut counts = WillEventCounts::default();
    for line in text.lines() {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        match value.get("kind").and_then(|v| v.as_str()) {
            Some("will_installed") => counts.will_installed += 1,
            Some("will_decided")
                if value.pointer("/details/publish").and_then(|v| v.as_bool()) == Some(true) =>
            {
                counts.will_publish_decided += 1;
            }
            Some("will_admitted") => counts.will_admitted += 1,
            Some("will_commit_observed") => counts.will_commit_observed += 1,
            Some("store_result")
                if value
                    .pointer("/details/committed_now")
                    .and_then(|v| v.as_bool())
                    == Some(true)
                    && matches!(
                        value.get("command_kind").and_then(|v| v.as_str()),
                        Some("Admission" | "RetainedQoS0")
                    ) =>
            {
                counts.regular_admissions += 1;
            }
            Some("connection_closed") => counts.connections_closed += 1,
            _ => {}
        }
    }
    counts
}

fn wait_for_events(broker: &Broker, pred: impl Fn(&WillEventCounts) -> bool) -> WillEventCounts {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let counts = will_event_counts(broker);
        if pred(&counts) || std::time::Instant::now() >= deadline {
            return counts;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_legacy_connection_without_a_will_publishes_none_when_lost() {
    let broker = Broker::start_with(&["--event-level", "audit"]);
    // Its session is kept, so that the markers are admissions of the store.
    let mut subscriber = Client::open(&broker);
    subscriber.send(&packet(
        0x10,
        &connect_body(V311, 0, b"will-subscriber", &[]),
    ));
    assert!(
        is_success(&subscriber.read()),
        "conformance-guard: subscriber-connected"
    );
    // Every non-$ topic on the wire; the audit event log below observes Will
    // and publication commits regardless of topic (including `$` topics and
    // topics with no subscribers).
    subscribe(&mut subscriber, V311, 1, b"#", 1, 1);
    let mut publisher = connected(&broker, V311, b"will-marker");
    // Control: the same loss with a Will shows it on the wire and in the
    // topic-independent event log.
    let mut control = Client::open(&broker);
    control.send(&will_connect(V311, b"with-will", b"w/t"));
    assert!(
        is_success(&control.read()),
        "conformance-guard: will-connected"
    );
    drop(control);
    let payloads = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    assert!(
        payloads.iter().any(|p| p == b"gone"),
        "conformance-guard: control-will-published ({} markers)",
        payloads.len()
    );
    let before = wait_for_events(&broker, |c| {
        c.will_installed >= 1
            && c.will_publish_decided >= 1
            && c.will_admitted >= 1
            && c.will_commit_observed >= 1
            && c.connections_closed >= 1
    });
    assert!(
        before.will_installed >= 1
            && before.will_publish_decided >= 1
            && before.will_admitted >= 1
            && before.will_commit_observed >= 1,
        "conformance-guard: control-will-events ({before:?})"
    );
    let mut plain = connected(&broker, V311, b"without-will");
    plain.send(&[0xc0, 0]);
    assert_eq!(
        plain.read(),
        Read1::Packet(0xd0, vec![]),
        "conformance-guard: plain-connected"
    );
    // No Will is held for the connection while open.
    let held = stored_wills(&broker, b"without-will", 0);
    drop(plain);
    let closed = wait_for_events(&broker, |c| {
        c.connections_closed > before.connections_closed
    });
    assert!(
        closed.connections_closed > before.connections_closed,
        "conformance-guard: plain-closed (before {before:?}, after {closed:?})"
    );
    let payloads = rounds(&mut subscriber, &mut publisher, V311, b"w/t");
    // Check both durable Will rows and topic-independent Will/publication
    // commits across teardown: zero Wills installed, decided, or admitted, and
    // only the 40 marker publications admitted.
    let at_loss = stored_wills(&broker, b"without-will", 0);
    let after = wait_for_events(&broker, |c| {
        c.regular_admissions >= before.regular_admissions + 40
    });
    assert!(
        held == 0
            && at_loss == 0
            && after.will_installed == before.will_installed
            && after.will_publish_decided == before.will_publish_decided
            && after.will_admitted == before.will_admitted
            && after.will_commit_observed == before.will_commit_observed
            && after.regular_admissions == before.regular_admissions + 40
            && payloads.len() == 40
            && payloads.iter().all(|p| p == b"marker"),
        "conformance-assert: no-will-no-publication (held {held}, at_loss {at_loss}, before {before:?}, after {after:?}, wire {payloads:?})"
    );
}

/// A DISCONNECT with reserved flags set is malformed, not a normal
/// DISCONNECT: the Will is published.
fn will_after_malformed_disconnect(level: u8, first: u8) -> (Read1, bool, Vec<Vec<u8>>) {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"will-subscriber");
    subscribe(&mut subscriber, level, 1, b"w/t", 1, 1);
    let mut publisher = connected(&broker, level, b"will-marker");
    let mut will = Client::open(&broker);
    will.send(&will_connect(level, b"will-flags", b"w/t"));
    assert!(
        is_success(&will.read()),
        "conformance-guard: will-connected"
    );
    will.send(&[first, 0]);
    // The broker's answer, then the close observed passively: nothing more
    // is sent on this connection.
    let read = will.read();
    let closed = read == Read1::Closed || will.closed_within(Duration::from_secs(3));
    (
        read,
        closed,
        rounds(&mut subscriber, &mut publisher, level, b"w/t"),
    )
}

/// The flag values of a DISCONNECT that are not 0000, with what each gave
/// when it was not `expected` (the broker's answer and its close) or did
/// not publish the Will, which only a DISCONNECT read as malformed does.
fn disconnect_flags_not_malformed(
    level: u8,
    expected: fn(&Read1, bool) -> bool,
) -> Vec<(u8, Read1, bool, bool)> {
    (0x1u8..=0xf)
        .map(|flags| {
            let (read, closed, wills) = will_after_malformed_disconnect(level, 0xe0 | flags);
            let will = wills.iter().any(|p| p == b"gone");
            (flags, read, closed, will)
        })
        .filter(|(_, read, closed, will)| !(expected(read, *closed) && *will))
        .collect()
}

#[test]
fn a_disconnect_with_reserved_flags_is_malformed() {
    // Each of the 15 flag values but 0000 is malformed: the broker sends a
    // DISCONNECT 0x81 (Malformed Packet), closes, and publishes the Will.
    let wrong = disconnect_flags_not_malformed(V5, |read, closed| {
        matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x81)) && closed
    });
    assert!(
        wrong.is_empty(),
        "conformance-assert: disconnect-flags-malformed (flags, answer, closed, Will published: {wrong:02x?})"
    );
}

#[test]
fn a_legacy_disconnect_with_reserved_flags_is_malformed() {
    // Each of the 15 flag values but 0000 is malformed: the broker closes
    // (MQTT 3.1.1 has no DISCONNECT from a server) and publishes the Will.
    let wrong = disconnect_flags_not_malformed(V311, |read, _| *read == Read1::Closed);
    assert!(
        wrong.is_empty(),
        "conformance-assert: legacy-disconnect-flags-malformed (flags, answer, closed, Will published: {wrong:02x?})"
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
