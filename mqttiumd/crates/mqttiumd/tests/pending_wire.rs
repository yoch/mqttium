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

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mqttiumd_contract::ids::SessionId;
use mqttiumd_store_api::DurableState;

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

#[derive(Debug, Default, PartialEq, Eq)]
struct StoreView {
    routes: Vec<Vec<u8>>,
    outbound: Vec<u16>,
    inbound: Vec<u16>,
    /// The payload of each copy the session is owed, sorted.
    owed: Vec<Vec<u8>>,
    payload_bytes: u64,
    references: u64,
}

fn durable_state(broker: &Broker) -> DurableState {
    mqttiumd_store_sqlite::SqliteStore::inspect(&broker.dir.join("store.sqlite"))
        .expect("inspect the store")
}

fn session_of(state: &DurableState, client_id: &[u8]) -> Option<SessionId> {
    state
        .sessions
        .iter()
        .find(|(_, record)| record.client_id == client_id)
        .map(|(id, _)| *id)
}

fn inspect_session(broker: &Broker, client_id: &[u8]) -> Option<StoreView> {
    let state = durable_state(broker);
    session_of(&state, client_id).map(|session| session_view(&state, session))
}

/// What the store holds for `session`, whether or not the session itself is
/// still recorded.
fn session_view(state: &DurableState, session: SessionId) -> StoreView {
    let mut routes: Vec<Vec<u8>> = state
        .routes
        .iter()
        .filter(|(_, targets)| targets.iter().any(|t| t.session == session))
        .map(|(filter, _)| filter.clone())
        .collect();
    routes.sort();
    let mut outbound: Vec<u16> = state
        .outbound
        .values()
        .filter(|r| r.target == session)
        .map(|r| r.packet_id.get())
        .collect();
    outbound.sort();
    let mut inbound: Vec<u16> = state
        .inbound
        .keys()
        .filter(|(s, _)| *s == session)
        .map(|(_, pid)| pid.get())
        .collect();
    inbound.sort();
    let mut owed: Vec<Vec<u8>> = state
        .obligations
        .iter()
        .filter(|(_, r)| r.target == session)
        .map(|(delivery, _)| {
            let payload = state.publications[&delivery.publication].payload;
            state.payloads[&payload].bytes.as_slice().to_vec()
        })
        .collect();
    owed.sort();
    StoreView {
        routes,
        outbound,
        inbound,
        owed,
        payload_bytes: state.accounts.payload_bytes.get(),
        references: state.accounts.references.get(),
    }
}

/// The store once `done` holds of it, or as it is after 5 s.
fn state_until(broker: &Broker, done: impl Fn(&DurableState) -> bool) -> DurableState {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let state = durable_state(broker);
        if done(&state) || Instant::now() >= deadline {
            return state;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn store_until(broker: &Broker, client_id: &[u8], done: impl Fn(&StoreView) -> bool) -> StoreView {
    let state = state_until(broker, |state| {
        session_of(state, client_id).is_some_and(|session| done(&session_view(state, session)))
    });
    session_of(&state, client_id)
        .map(|session| session_view(&state, session))
        .unwrap_or_default()
}

fn wire_packet_len(body_len: usize) -> usize {
    let mut header = vec![0u8];
    varint(body_len, &mut header);
    header.len() + body_len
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

    /// Reads `buf` before `deadline`. Returns `Ok(true)` when filled, `Ok(false)`
    /// on EOF/reset before `deadline`, or `Err(())` if `deadline` elapses.
    fn read_exact_by(&mut self, buf: &mut [u8], deadline: Instant) -> Result<bool, ()> {
        let mut filled = 0;
        while filled < buf.len() {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(());
            }
            self.stream.set_read_timeout(Some(left)).unwrap();
            match self.stream.read(&mut buf[filled..]) {
                Ok(0) => {
                    return if Instant::now() <= deadline {
                        Ok(false)
                    } else {
                        Err(())
                    };
                }
                Ok(n) => filled += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    return Err(());
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::UnexpectedEof
                            | ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                            | ErrorKind::BrokenPipe
                    ) =>
                {
                    return if Instant::now() <= deadline {
                        Ok(false)
                    } else {
                        Err(())
                    };
                }
                Err(e) => panic!("conformance-guard: read-by ({e})"),
            }
        }
        if Instant::now() <= deadline {
            Ok(true)
        } else {
            Err(())
        }
    }

    /// Reads one complete packet or EOF/reset under a single `deadline`,
    /// rechecking `Instant::now() <= deadline` after every read.
    fn read_by(&mut self, deadline: Instant) -> Option<Read1> {
        let result = (|| {
            let mut first = [0u8; 1];
            match self.read_exact_by(&mut first, deadline) {
                Ok(true) => {}
                Ok(false) => return Some(Read1::Closed),
                Err(()) => return None,
            }
            let (mut length, mut shift) = (0usize, 0);
            loop {
                let mut byte = [0u8; 1];
                match self.read_exact_by(&mut byte, deadline) {
                    Ok(true) => {}
                    Ok(false) => return Some(Read1::Closed),
                    Err(()) => return None,
                }
                length |= usize::from(byte[0] & 0x7f) << shift;
                shift += 7;
                if byte[0] & 0x80 == 0 {
                    break;
                }
            }
            let mut body = vec![0u8; length];
            if !body.is_empty() {
                match self.read_exact_by(&mut body, deadline) {
                    Ok(true) => {}
                    Ok(false) => return Some(Read1::Closed),
                    Err(()) => return None,
                }
            }
            Some(Read1::Packet(first[0], body))
        })();
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        result
    }

    /// The next packet, or the close, completed within `limit`; `None` when
    /// `limit` elapses first. Nothing is sent.
    fn read_within(&mut self, limit: Duration) -> Option<Read1> {
        self.read_by(Instant::now() + limit)
    }

    /// The packets read until the broker closes the connection or `deadline`
    /// passes, and whether raw EOF/reset was observed by `deadline` (rechecked
    /// after the read so a suspended thread cannot credit a later timeout).
    fn until_closed(&mut self, deadline: Instant) -> (Vec<Read1>, bool) {
        let mut read = Vec::new();
        loop {
            match self.read_by(deadline) {
                Some(Read1::Closed) => return (read, Instant::now() <= deadline),
                Some(packet) => read.push(packet),
                None => return (read, false),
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
    let read = unanswered(client, level);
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

/// Reads one PUBLISH and answers nothing.
fn unanswered(client: &mut Client, level: u8) -> Forwarded {
    match client.read() {
        Read1::Packet(first, body) if first >> 4 == 3 => decode_publish(level, first, &body),
        other => panic!("conformance-guard: forwarded-publish ({other:02x?})"),
    }
}

fn decode_publish(level: u8, first: u8, body: &[u8]) -> Forwarded {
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
    Forwarded {
        first,
        topic,
        packet_id,
        properties,
        payload: body[at..].to_vec(),
    }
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

/// Publishes a level-5 QoS 2 message from `publisher` and completes its
/// exchange up to the PUBCOMP.
fn publish_completed(publisher: &mut Client, id: u16, topic: &[u8], payload: &[u8]) {
    let id_bytes = id.to_be_bytes();
    publisher.send(&publish(V5, 2, id, topic, &[], payload));
    let rec = publisher.read();
    assert!(
        matches!(&rec, Read1::Packet(0x50, ack) if ack[..2] == id_bytes),
        "conformance-guard: pubrec ({rec:02x?})"
    );
    publisher.send(&packet(0x62, &id_bytes));
    let comp = publisher.read();
    assert!(
        matches!(&comp, Read1::Packet(0x70, ack) if ack[..2] == id_bytes),
        "conformance-guard: pubcomp ({comp:02x?})"
    );
}

/// Publishes from `publisher` at `qos` 1 or 2 and completes the exchange.
fn publish_at(publisher: &mut Client, qos: u8, id: u16, topic: &[u8], payload: &[u8]) {
    if qos == 1 {
        publish_acknowledged(publisher, V5, id, topic, &[], payload);
    } else {
        publish_completed(publisher, id, topic, payload);
    }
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

/// Sends a QoS 0 marker on `markers` from `publisher`, then reads what
/// `subscriber` at `level` receives up to that marker: the deliveries on
/// other topics. With `complete`, each delivery and each PUBREL is answered
/// where it comes, carrying every exchange to its end; without, nothing is.
fn marker_round(
    subscriber: &mut Client,
    publisher: &mut Client,
    level: u8,
    markers: &[u8],
    complete: bool,
) -> Vec<Forwarded> {
    marker(publisher, V5, markers);
    let mut deliveries = Vec::new();
    loop {
        let Read1::Packet(first, body) = subscriber.read() else {
            panic!("conformance-guard: delivery");
        };
        if first == 0x62 {
            if complete {
                subscriber.send(&packet(0x70, &body[..2]));
            }
            continue;
        }
        assert!(first >> 4 == 3, "conformance-guard: publish ({first:02x})");
        let read = decode_publish(level, first, &body);
        if read.topic == markers {
            return deliveries;
        }
        if complete && let Some(id) = read.packet_id {
            answer_delivery(subscriber, first, id.to_be_bytes());
        }
        deliveries.push(read);
    }
}

/// A PUBACK to a QoS 1 delivery, a positive PUBREC to a QoS 2 one.
fn answer_delivery(subscriber: &mut Client, first: u8, id: [u8; 2]) {
    let kind = if (first >> 1) & 3 == 1 { 0x40 } else { 0x50 };
    subscriber.send(&packet(kind, &id));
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
    let first = client.read_within(Duration::from_secs(5));
    let second = client.read_within(Duration::from_secs(5));
    assert!(
        matches!(&first, Some(Read1::Packet(0x20, body)) if body.len() >= 2 && body[1] < 0x80)
            && (second == Some(Read1::Closed)
                || matches!(&second, Some(Read1::Packet(0xe0, body)) if body.first().is_some_and(|r| *r >= 0x80))),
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
    for flags in [0x03u8, 0x02 | 0x04 | 0x08] {
        let broker = Broker::start();
        let mut client = Client::open(&broker);
        // A Will with a Will Delay Interval (outside the profile) replaces
        // the Will QoS 2 of the doc comment, accepted since Will QoS 0 and
        // 2 are; the doc comment is part of the review digests of this
        // file's claims and is corrected at the next review pass. Will
        // Properties: Will Delay Interval 10 s; Will Topic, Payload.
        let tail: &[u8] = if flags & 0x04 != 0 {
            &[5, 0x18, 0, 0, 0, 10, 0, 3, b'w', b'/', b't', 0, 1, b'x']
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
    // Each nonzero pattern of the two Will QoS bits.
    for will_qos in [0x08, 0x10, 0x18] {
        let read = connect_answer(0x02 | will_qos, b"will-qos-bit");
        assert!(
            refused_or_closed(&read),
            "conformance-assert: v5-will-qos-without-flag-refused (Will QoS bits {will_qos:#04x}: {read:02x?})"
        );
    }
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

/// The property `id` holding the string `value`.
fn string_property(id: u8, value: &[u8]) -> Vec<u8> {
    let mut property = vec![id];
    bytes_field(value, &mut property);
    property
}

/// The answer to a QoS 1 PUBLISH whose string property `id` holds `valid`,
/// which must be a PUBACK, then the answer when it holds each of `refused`.
fn string_property_answers(
    id: u8,
    valid: &[u8],
    refused: &[&[u8]],
    client_id: &[u8],
) -> Vec<(Vec<u8>, Read1)> {
    let control = publish_answer(&string_property(id, valid), client_id);
    assert!(
        matches!(control, Read1::Packet(0x40, _)),
        "conformance-guard: valid-property-accepted ({valid:02x?}: {control:02x?})"
    );
    refused
        .iter()
        .map(|value| {
            let read = publish_answer(&string_property(id, value), client_id);
            (value.to_vec(), read)
        })
        .collect()
}

#[test]
fn a_response_topic_must_be_utf8() {
    let answers = string_property_answers(
        0x08,
        "r/\u{e9}".as_bytes(),
        // Not UTF-8, U+0000, and the surrogate U+D800 that UTF-8 cannot encode.
        &[b"r/\xff", b"r/\0", b"r/\xed\xa0\x80"],
        b"response-utf8",
    );
    assert!(
        answers.iter().all(|(_, read)| malformed_or_closed(read)),
        "conformance-assert: response-topic-utf8 ({answers:02x?})"
    );
}

#[test]
fn a_response_topic_has_no_wildcard() {
    // Each wildcard character as a whole level and inside a level.
    let answers = string_property_answers(
        0x08,
        b"r/a",
        &[b"r/#", b"r/+", b"r/a#", b"r/a+b"],
        b"response-wildcard",
    );
    assert!(
        answers.iter().all(|(_, read)| malformed_or_closed(read)),
        "conformance-assert: response-topic-no-wildcard ({answers:02x?})"
    );
}

#[test]
fn a_content_type_must_be_utf8() {
    let answers = string_property_answers(
        0x03,
        "c\u{e9}".as_bytes(),
        &[b"c\xff", b"c\0", b"c\xed\xa0\x80"],
        b"content-utf8",
    );
    assert!(
        answers.iter().all(|(_, read)| malformed_or_closed(read)),
        "conformance-assert: content-type-utf8 ({answers:02x?})"
    );
}

/// A level-5 client with Keep Alive 1 s sends a SUBSCRIBE whose options
/// byte is `options`: the DISCONNECT it reads, and the time from it to the
/// close (a connection left open is closed by Keep Alive, after 1.5 s).
fn refused_then(options: u8, client_id: &[u8]) -> (Read1, Read1, Duration) {
    refused_after(&subscribe_request(V5, 1, b"e/t", options), client_id)
}

/// As `refused_then`, the client sending the packet `refused`.
fn refused_after(refused: &[u8], client_id: &[u8]) -> (Read1, Read1, Duration) {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&connect_v5_keep_alive(0x02, 1, &[], client_id));
    let read = client.read();
    assert!(
        is_success(&read),
        "conformance-guard: connected ({read:02x?})"
    );
    client.send(refused);
    let disconnect = client.read();
    let at = std::time::Instant::now();
    let after = client.read();
    (disconnect, after, at.elapsed())
}

/// The time a refusal has to be read and the connection closed.
const REFUSAL_BOUND: Duration = Duration::from_secs(1);

/// Opens a level-5 connection with `connect` (Keep Alive 60 s) and, once a
/// success CONNACK answers it, writes `refused`; without `refused`, the
/// CONNECT is the refused packet. Returns the packets read and whether the
/// broker closed the connection, both by one deadline taken before the
/// refused bytes are written, `REFUSAL_BOUND` later (for a refused CONNECT,
/// before the connection is opened). No other clock of the broker can close
/// the connection by then: neither the CONNECT deadline, 3 s from the
/// accept, nor Keep Alive, 90 s after the last packet.
fn refusal_within(connect: &[u8], refused: Option<&[u8]>) -> (Vec<Read1>, bool) {
    let broker = Broker::start();
    let mut deadline = Instant::now() + REFUSAL_BOUND;
    let mut client = Client::open(&broker);
    client.send(connect);
    if let Some(refused) = refused {
        let read = client.read();
        assert!(
            is_success(&read),
            "conformance-guard: connected ({read:02x?})"
        );
        deadline = Instant::now() + REFUSAL_BOUND;
        client.send(refused);
    }
    client.until_closed(deadline)
}

/// The packet type and reason code of a CONNACK or a DISCONNECT.
fn reason_of(read: &Read1) -> Option<(u8, u8)> {
    match read {
        Read1::Packet(0x20, body) => body.get(1).map(|reason| (0x20, *reason)),
        Read1::Packet(0xe0, body) => body.first().map(|reason| (0xe0, *reason)),
        _ => None,
    }
}

#[test]
fn a_malformed_packet_closes_the_connection() {
    // A malformed body, a Protocol Error, and a malformed fixed header (a
    // SUBSCRIBE whose reserved flags are 0000), refused by the reader of the
    // header before any body.
    let mut fixed_header = subscribe_request(V5, 1, b"e/t", 0);
    fixed_header[0] = 0x80;
    for (refused, reason) in [
        (subscribe_request(V5, 1, b"e/t", 0xc0), 0x81),
        (subscribe_request(V5, 1, b"e/t", 0x03), 0x82),
        (fixed_header, 0x81),
    ] {
        let (read, closed) =
            refusal_within(&connect_v5(0x02, &[], b"malformed-closed"), Some(&refused));
        assert!(
            read.iter().all(|r| reason_of(r) == Some((0xe0, reason))),
            "conformance-guard: disconnect-reason ({reason:#04x} expected for {refused:02x?}: {read:02x?})"
        );
        assert!(
            read.len() == 1 && closed,
            "conformance-assert: malformed-closed ({refused:02x?}: read {read:02x?}, closed {closed}, within {REFUSAL_BOUND:?} of the write)"
        );
    }
}

#[test]
fn a_server_disconnect_is_followed_by_the_close() {
    let (read, closed) = refusal_within(
        &connect_v5(0x02, &[], b"protocol-error-closed"),
        Some(&subscribe_request(V5, 1, b"e/t", 0x03)),
    );
    assert!(
        read.first().and_then(reason_of) == Some((0xe0, 0x82)),
        "conformance-guard: disconnect-0x82 ({read:02x?})"
    );
    assert!(
        read.len() == 1 && closed,
        "conformance-assert: disconnect-then-close (read {read:02x?}, closed {closed}, within {REFUSAL_BOUND:?} of the write)"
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
    // Share a 7-byte prefix ("session") so a broker that truncates ClientIds
    // collides them; give alpha and beta distinct subscriptions and offline
    // deliveries, and check a never-seen gamma sharing the same prefix.
    let (mut alpha, _) = session(&broker, 0x02, b"session-alpha");
    subscribe(&mut alpha, V5, 1, b"id/alpha", 1, 1);
    subscribe(&mut alpha, V5, 2, b"id/m", 0, 0);
    alpha.send(&[0xe0, 0]);
    assert_eq!(
        alpha.read(),
        Read1::Closed,
        "conformance-guard: alpha-disconnected"
    );
    let (mut beta, _) = session(&broker, 0x02, b"session-beta");
    subscribe(&mut beta, V5, 1, b"id/beta", 1, 1);
    subscribe(&mut beta, V5, 2, b"id/m", 0, 0);
    beta.send(&[0xe0, 0]);
    assert_eq!(
        beta.read(),
        Read1::Closed,
        "conformance-guard: beta-disconnected"
    );
    let mut publisher = connected(&broker, V5, b"id-pub");
    publish_acknowledged(&mut publisher, V5, 1, b"id/alpha", &[], b"for-alpha");
    publish_acknowledged(&mut publisher, V5, 2, b"id/beta", &[], b"for-beta");
    let (mut alpha_again, alpha_resumed) = session(&broker, 0x00, b"session-alpha");
    let alpha_got = payloads_within_markers(
        &mut alpha_again,
        &mut publisher,
        b"id/m",
        &[b"for-alpha"],
        4,
    );
    let (mut beta_again, beta_resumed) = session(&broker, 0x00, b"session-beta");
    let beta_got =
        payloads_within_markers(&mut beta_again, &mut publisher, b"id/m", &[b"for-beta"], 4);
    let (_gamma, gamma_present) = session(&broker, 0x00, b"session-gamma");
    assert!(
        alpha_resumed
            && beta_resumed
            && !gamma_present
            && alpha_got == [b"for-alpha".to_vec()]
            && beta_got == [b"for-beta".to_vec()],
        "conformance-assert: client-id-identifies-session (alpha resumed {alpha_resumed} got {alpha_got:?}, beta resumed {beta_resumed} got {beta_got:?}, gamma present {gamma_present})"
    );
}

#[test]
fn a_session_whose_expiry_passed_is_discarded() {
    // Verify both the smallest positive interval (1 s) and a second finite
    // interval (2 s).
    for expiry_secs in [1u32, 2u32] {
        let broker = Broker::start();
        let client_id = format!("short-session-{expiry_secs}");
        let client_bytes = client_id.as_bytes();
        let mut expiry_prop = [0x11, 0, 0, 0, 0];
        expiry_prop[1..5].copy_from_slice(&expiry_secs.to_be_bytes());
        let mut first = Client::open(&broker);
        first.send(&connect_v5(0x02, &expiry_prop, client_bytes));
        assert!(
            is_success(&first.read()),
            "conformance-guard: connected ({expiry_secs}s)"
        );
        subscribe(&mut first, V5, 1, b"ex/t", 1, 1);
        first.send(&[0xe0, 0]);
        assert_eq!(
            first.read(),
            Read1::Closed,
            "conformance-guard: disconnected ({expiry_secs}s)"
        );
        let mut publisher = connected(&broker, V5, b"ex-pub");
        publish_acknowledged(&mut publisher, V5, 1, b"ex/t", &[], b"debt");
        let seeded = store_until(&broker, client_bytes, |v| {
            v.routes.iter().any(|r| r == b"ex/t") && v.owed.len() == 1
        });
        assert!(
            seeded.routes.iter().any(|r| r == b"ex/t") && seeded.owed.len() == 1,
            "conformance-guard: session-seeded ({expiry_secs}s: {seeded:?})"
        );
        let original = session_of(&durable_state(&broker), client_bytes).unwrap();
        // While the client stays offline: once `expiry_secs` has passed, the
        // session, its route and its debt are gone before anything else is
        // published, and a later publication on its filter is owed to no
        // session.
        let discarded = |state: &DurableState| {
            let remnant = session_view(state, original);
            !state.sessions.contains_key(&original)
                && session_of(state, client_bytes).is_none()
                && remnant.routes.is_empty()
                && remnant.owed.is_empty()
        };
        let expired = state_until(&broker, discarded);
        assert!(
            discarded(&expired),
            "conformance-assert: expired-session-discarded ({expiry_secs}s before the next publication, session {original:?} recorded {}, its store {:?})",
            expired.sessions.contains_key(&original),
            session_view(&expired, original)
        );
        publish_acknowledged(&mut publisher, V5, 2, b"ex/t", &[], b"after-expiry");
        let offline = durable_state(&broker);
        let remnant = session_view(&offline, original);
        assert!(
            !offline.sessions.contains_key(&original)
                && session_of(&offline, client_bytes).is_none()
                && remnant.routes.is_empty()
                && remnant.owed.is_empty(),
            "conformance-assert: expired-session-discarded ({expiry_secs}s before the reconnection, session {original:?} recorded {}, its store {remnant:?})",
            offline.sessions.contains_key(&original)
        );
        let (mut second, present) = session(&broker, 0x00, client_bytes);
        // Subscribe a fresh marker filter only; neither the old queued debt nor
        // a new publication on `ex/t` may be delivered, and the old
        // route/obligation must be gone from the store.
        subscribe(&mut second, V5, 2, b"ex/marker", 0, 0);
        publish_acknowledged(&mut publisher, V5, 3, b"ex/t", &[], b"after-reconnection");
        let leaked =
            payloads_within_markers(&mut second, &mut publisher, b"ex/marker", &[b"never"], 0);
        let after = store_until(&broker, client_bytes, |v| {
            !v.routes.iter().any(|r| r == b"ex/t") && v.owed.is_empty()
        });
        assert!(
            !present
                && leaked.is_empty()
                && !after.routes.iter().any(|r| r == b"ex/t")
                && after.owed.is_empty(),
            "conformance-assert: expired-session-discarded ({expiry_secs}s: present {present}, leaked {leaked:?}, store {after:?})"
        );
    }
}

/// The properties of a CONNECT for a session that ends with its connection,
/// whose messages are in memory, and for one that is kept, whose messages are
/// in the store.
fn sessions() -> [&'static [u8]; 2] {
    [&[], &[0x11, 0, 0, 1, 44]]
}

/// A subscriber of Receive Maximum `maximum`, subscribed to `rm/t` at QoS 2
/// and `rm/marker` at QoS 0.
fn receive_maximum_subscriber(
    broker: &Broker,
    maximum: u16,
    client_id: &[u8],
    session: &[u8],
) -> Client {
    let mut subscriber = Client::open(broker);
    let mut properties = [&[0x21][..], session].concat();
    properties.splice(1..1, maximum.to_be_bytes());
    subscriber.send(&connect_v5(0x02, &properties, client_id));
    assert!(
        is_success(&subscriber.read()),
        "conformance-guard: connected"
    );
    subscribe(&mut subscriber, V5, 1, b"rm/t", 2, 2);
    subscribe(&mut subscriber, V5, 2, b"rm/marker", 0, 0);
    subscriber
}

/// A subscriber of Receive Maximum `maximum` (`receive_maximum_subscriber`),
/// then one publication on `rm/t` at each QoS of `publications`. Returns how
/// many deliveries it read over ten rounds of a QoS 0 marker 50 ms apart,
/// answering none (a QoS 1 or 2 delivery may follow a marker sent after
/// it). Once it completes those exchanges, every other publication must
/// follow: the deliveries held were held, not lost.
fn within_receive_maximum(maximum: u16, publications: &[u8], client_id: &[u8]) -> [usize; 2] {
    sessions().map(|session| within_maximum_of(session, maximum, publications, client_id))
}

fn within_maximum_of(session: &[u8], maximum: u16, publications: &[u8], client_id: &[u8]) -> usize {
    let broker = Broker::start();
    let mut subscriber = receive_maximum_subscriber(&broker, maximum, client_id, session);
    let mut publisher = connected(&broker, V5, b"rm-publisher");
    for (id, qos) in (1..).zip(publications) {
        publish_at(&mut publisher, *qos, id, b"rm/t", b"q");
    }
    let mut held = Vec::new();
    for _ in 0..10 {
        held.extend(marker_round(
            &mut subscriber,
            &mut publisher,
            V5,
            b"rm/marker",
            false,
        ));
        std::thread::sleep(Duration::from_millis(50));
    }
    for read in &held {
        let id = read.packet_id.expect("conformance-guard: qos-1-or-2");
        answer_delivery(&mut subscriber, read.first, id.to_be_bytes());
    }
    let mut delivered = held.len();
    for _ in 0..40 {
        if delivered == publications.len() {
            break;
        }
        delivered += marker_round(&mut subscriber, &mut publisher, V5, b"rm/marker", true).len();
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(
        delivered,
        publications.len(),
        "conformance-guard: held-deliveries-follow ({} held)",
        held.len()
    );
    held.len()
}

/// The QoS 2 half of the Receive Maximum: each slot of the window is held
/// by a QoS 2 exchange past its positive PUBREC and its PUBREL, and
/// `completed` of them are then finished by a PUBCOMP, with two more
/// publications queued than the window holds. No PUBLISH replaces them
/// before a PUBCOMP, and over ten marker rounds after, no more than
/// PUBCOMPs were sent.
#[test]
fn an_unfinished_qos2_exchange_stays_within_the_receive_maximum() {
    for (maximum, completed, session) in [
        (1u16, 0usize, sessions()[0]),
        (2, 1, sessions()[0]),
        (1, 0, sessions()[1]),
        (2, 1, sessions()[1]),
    ] {
        let broker = Broker::start();
        let mut subscriber = receive_maximum_subscriber(&broker, maximum, b"rm-qos2", session);
        let mut publisher = connected(&broker, V5, b"rm-qos2-publisher");
        for id in 1..=maximum + 2 {
            publish_completed(&mut publisher, id, b"rm/t", b"q");
        }
        let mut ids = Vec::new();
        for _ in 0..maximum {
            let read = unanswered(&mut subscriber, V5);
            assert_eq!(read.first, 0x34, "conformance-guard: first-qos2-send");
            let id = read.packet_id.unwrap().to_be_bytes();
            subscriber.send(&packet(0x50, &id));
            ids.push(id);
        }
        // Before any PUBCOMP, through the PUBRELs and ten marker rounds after
        // them, any PUBLISH is a replacement, and none may come.
        let (mut early, mut released) = (0, 0);
        while released < ids.len() {
            match subscriber.read() {
                Read1::Packet(0x62, body) if ids.contains(&[body[0], body[1]]) => released += 1,
                Read1::Packet(first, _) if first >> 4 == 3 => early += 1,
                other => panic!("conformance-guard: pubrel-read ({other:02x?})"),
            }
        }
        let rounds = |subscriber: &mut Client, publisher: &mut Client| {
            (0..10)
                .map(|_| {
                    let sent = marker_round(subscriber, publisher, V5, b"rm/marker", false).len();
                    std::thread::sleep(Duration::from_millis(50));
                    sent
                })
                .sum::<usize>()
        };
        early += rounds(&mut subscriber, &mut publisher);
        // Then one replacement at most for each PUBCOMP.
        for id in &ids[..completed] {
            subscriber.send(&packet(0x70, id));
        }
        let late = if completed > 0 {
            rounds(&mut subscriber, &mut publisher)
        } else {
            0
        };
        assert!(
            early == 0 && late <= completed,
            "conformance-assert: qos2-within-receive-maximum ({early} sent before any PUBCOMP, {late} after {completed} PUBCOMP, maximum {maximum})"
        );
    }
}

/// MQTT-3.1.2-25: a subscriber of Maximum Packet Size 128, then 300, and
/// Receive Maximum 1. On topic `tl/t` (4 bytes) with QoS 1 and empty
/// properties, the variable header is 9 bytes. Under 128, a 117-byte payload
/// makes an exact 128-byte packet (1 + 1 + 126 = 128) and a 118-byte one a
/// 129-byte packet (1 + 1 + 127 = 129: body <= 128, whole packet > 128); under
/// 300, where the Remaining Length takes two bytes, these are payloads of 288
/// (1 + 2 + 297) and 289. The exact-fit packet is delivered, the one a byte
/// longer and a much longer one are discarded without holding Receive
/// Maximum, and a following short message arrives.
#[test]
fn a_too_large_delivery_is_discarded_as_if_completed() {
    for (maximum, exact_fit, session) in [
        (128u16, 117, sessions()[0]),
        (300, 288, sessions()[0]),
        (128, 117, sessions()[1]),
        (300, 288, sessions()[1]),
    ] {
        let broker = Broker::start();
        let mut subscriber = Client::open(&broker);
        let [high, low] = maximum.to_be_bytes();
        let limits = [0x21, 0, 1, 0x27, 0, 0, high, low];
        subscriber.send(&connect_v5(
            0x02,
            &[&limits, session].concat(),
            b"too-large",
        ));
        assert!(
            is_success(&subscriber.read()),
            "conformance-guard: connected"
        );
        let maximum = usize::from(maximum);
        subscribe(&mut subscriber, V5, 1, b"tl/t", 1, 1);
        subscribe(&mut subscriber, V5, 2, b"tl/m", 0, 0);
        let mut publisher = connected(&broker, V5, b"too-large-publisher");
        let payload = vec![b'E'; exact_fit];
        publish_acknowledged(&mut publisher, V5, 1, b"tl/t", &[], &payload);
        let exact = subscriber.read();
        let Read1::Packet(first, exact_body) = &exact else {
            panic!("conformance-guard: exact-fit-delivery ({maximum}: {exact:02x?})");
        };
        assert!(
            *first >> 4 == 3
                && wire_packet_len(exact_body.len()) == maximum
                && exact_body.ends_with(&payload),
            "conformance-guard: exact-fit-{maximum} (wire len {}, first {first:#04x})",
            wire_packet_len(exact_body.len())
        );
        let exact_id = [exact_body[6], exact_body[7]];
        subscriber.send(&packet(0x40, &exact_id));
        // One byte over (the body alone would fit), a much larger payload,
        // then a fitting short message.
        let over = vec![b'O'; exact_fit + 1];
        publish_acknowledged(&mut publisher, V5, 2, b"tl/t", &[], &over);
        publish_acknowledged(
            &mut publisher,
            V5,
            3,
            b"tl/t",
            &[],
            &vec![b'L'; 3 * maximum],
        );
        publish_acknowledged(&mut publisher, V5, 4, b"tl/t", &[], b"short");
        let mut read = Vec::new();
        for _ in 0..40 {
            marker(&mut publisher, V5, b"tl/m");
            loop {
                let Read1::Packet(first, body) = subscriber.read() else {
                    panic!("conformance-guard: delivery ({maximum}: read {read:02x?})");
                };
                assert!(first >> 4 == 3, "conformance-guard: publish ({first:02x})");
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                if body[2..2 + length] == *b"tl/m" {
                    break;
                }
                if first & 0x06 != 0 {
                    subscriber.send(&packet(0x40, &body[2 + length..4 + length]));
                }
                read.push(body);
            }
            if read.iter().any(|body| body.ends_with(b"short")) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            !read
                .iter()
                .any(|body| wire_packet_len(body.len()) > maximum),
            "conformance-assert: too-large-not-sent (maximum {maximum}, wire lengths {:?})",
            read.iter()
                .map(|b| wire_packet_len(b.len()))
                .collect::<Vec<_>>()
        );
        assert!(
            read.len() == 1 && read[0].ends_with(b"short"),
            "conformance-assert: discarded-as-completed (maximum {maximum}, read {read:02x?})"
        );
    }
}

#[test]
fn unacknowledged_publishes_stay_within_the_receive_maximum() {
    // QoS 1 and QoS 2 share one window, whichever is sent first.
    for publications in [[1, 2], [2, 1]] {
        let count = within_receive_maximum(1, &publications, b"rm-one");
        assert!(
            count == [1, 1],
            "conformance-assert: within-receive-maximum ({count:?} of QoS {publications:?} sent unanswered, maximum 1)"
        );
    }
    // At the maximum of 2, one delivery of each QoS fills the window. A
    // negative PUBREC (tested at the 0x80 boundary and at 0x97) ends the
    // QoS 2 exchange alone: while the QoS 1 delivery stays unanswered, one
    // of the two publications queued may follow, not both.
    for (reason, session) in [
        (0x80u8, sessions()[0]),
        (0x97, sessions()[0]),
        (0x80, sessions()[1]),
        (0x97, sessions()[1]),
    ] {
        let broker = Broker::start();
        let subscriber_id = format!("rm-negative-{reason:02x}");
        let mut subscriber =
            receive_maximum_subscriber(&broker, 2, subscriber_id.as_bytes(), session);
        let mut publisher = connected(&broker, V5, b"rm-publisher");
        for (id, qos) in (1..).zip([1, 2, 1, 2]) {
            publish_at(&mut publisher, qos, id, b"rm/t", b"q");
        }
        let window = [
            unanswered(&mut subscriber, V5),
            unanswered(&mut subscriber, V5),
        ];
        let qos = window.each_ref().map(|read| (read.first >> 1) & 3);
        assert!(
            qos.contains(&1) && qos.contains(&2),
            "conformance-guard: window-of-each-qos ({qos:?})"
        );
        let ended = window
            .iter()
            .find(|read| (read.first >> 1) & 3 == 2)
            .and_then(|read| read.packet_id)
            .expect("conformance-guard: qos-2-identifier");
        // Fence before sending the negative PUBREC: neither of the two queued
        // publications may arrive while both slots are still occupied.
        let mut early = 0;
        for _ in 0..4 {
            early += marker_round(&mut subscriber, &mut publisher, V5, b"rm/marker", false).len();
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            early, 0,
            "conformance-assert: within-receive-maximum ({early} sent before PUBREC {reason:#04x} with both slots occupied, maximum 2)"
        );
        let mut pubrec = ended.to_be_bytes().to_vec();
        pubrec.push(reason);
        subscriber.send(&packet(0x50, &pubrec));
        let mut replacements = 0;
        for _ in 0..10 {
            replacements +=
                marker_round(&mut subscriber, &mut publisher, V5, b"rm/marker", false).len();
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            replacements <= 1,
            "conformance-assert: within-receive-maximum ({replacements} sent after a PUBREC {reason:#04x} with the QoS 1 delivery unanswered, maximum 2)"
        );
    }
}

#[test]
fn the_initial_send_quota_does_not_exceed_the_receive_maximum() {
    // Non-zero and not above the maximum, at the maximum of 1 and of 2.
    for (maximum, publications) in [(1, &[1, 2][..]), (2, &[1, 2, 1])] {
        let count = within_receive_maximum(maximum, publications, b"rm-quota");
        assert!(
            (count.iter()).all(|count| (1..=usize::from(maximum)).contains(count)),
            "conformance-assert: initial-quota-within-receive-maximum ({count:?} of QoS {publications:?} sent unanswered, maximum {maximum})"
        );
    }
}

#[test]
fn a_send_quota_at_zero_sends_no_qos1_publish() {
    // A QoS 1 delivery takes the only slot and the next, at QoS 1 or 2,
    // waits; then a QoS 2 delivery takes it, and one at each QoS waits
    // (including a direct QoS 2 behind QoS 2 with no QoS 1 ahead of it).
    for publications in [&[1, 1][..], &[1, 2], &[2, 1, 2], &[2, 2]] {
        let count = within_receive_maximum(1, publications, b"rm-zero");
        assert!(
            count == [1, 1],
            "conformance-assert: quota-zero-stops ({count:?} of QoS {publications:?} sent with one unanswered, maximum 1)"
        );
    }
}

#[test]
fn an_unacknowledged_qos1_publish_is_sent_again() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"unacknowledged");
    subscribe(&mut first, V5, 1, b"ua/t", 1, 1);
    let mut publisher = connected(&broker, V5, b"unacknowledged-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"ua/t", &[], b"owed");
    let read = first.read();
    let Read1::Packet(sent_first, sent_body) = &read else {
        panic!("conformance-guard: first-delivery ({read:02x?})");
    };
    assert!(
        *sent_first & 0x0e == 0x02 && sent_body.len() >= 8,
        "conformance-guard: first-delivery ({read:02x?})"
    );
    let orig_id = u16::from_be_bytes([sent_body[6], sent_body[7]]);
    // Not acknowledged: the connection is lost.
    drop(first);
    std::thread::sleep(Duration::from_millis(300));
    let (mut second, present) = session(&broker, 0x00, b"unacknowledged");
    assert!(present, "conformance-guard: resumed");
    // Subscribe a marker filter without acknowledging replayed PUBLISHes yet,
    // so we can inspect the replayed DUP flag & Packet Identifier and test
    // that only the matching PUBACK retires the exchange.
    second.send(&subscribe_request(V5, 2, b"ua/marker", 0));
    let owed = |read: &Forwarded| read.topic == b"ua/t" && read.payload == b"owed";
    let mut replayed: Option<Forwarded> = None;
    for _ in 0..8 {
        match second.read() {
            Read1::Packet(0x90, body) if body[..2] == [0, 2] => break,
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let read = decode_publish(V5, first, &body);
                if owed(&read) {
                    replayed = Some(read);
                }
            }
            other => panic!("conformance-guard: subscribed ({other:02x?})"),
        }
    }
    for _ in 0..40 {
        if replayed.is_some() {
            break;
        }
        replayed = marker_round(&mut second, &mut publisher, V5, b"ua/marker", false)
            .into_iter()
            .find(owed);
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        replayed
            .as_ref()
            .is_some_and(|read| read.first & 0x0e == 0x0a && read.packet_id == Some(orig_id)),
        "conformance-assert: unacknowledged-kept (expected DUP=1 replay of {orig_id}, got {replayed:02x?})"
    );
    // A PUBACK with a different Packet Identifier must NOT retire `orig_id`.
    // The SUBACK that follows is sent once its subscription is committed,
    // after any store work the PUBACK before it caused.
    let wrong_id: u16 = if orig_id == 1 { 2 } else { 1 };
    second.send(&packet(0x40, &wrong_id.to_be_bytes()));
    subscribe(&mut second, V5, 3, b"ua/fence-1", 0, 0);
    let after_wrong = inspect_session(&broker, b"unacknowledged").unwrap_or_default();
    assert!(
        after_wrong.outbound.contains(&orig_id) && after_wrong.owed == [b"owed".to_vec()],
        "conformance-assert: unacknowledged-kept (wrong PUBACK {wrong_id} retired {orig_id}: {after_wrong:?})"
    );
    // Only the matching PUBACK retires `orig_id`.
    second.send(&packet(0x40, &orig_id.to_be_bytes()));
    subscribe(&mut second, V5, 4, b"ua/fence-2", 0, 0);
    let after_right = store_until(&broker, b"unacknowledged", |v| {
        v.outbound.is_empty() && v.owed.is_empty()
    });
    assert!(
        after_right.outbound.is_empty() && after_right.owed.is_empty(),
        "conformance-assert: unacknowledged-kept (matching PUBACK {orig_id} did not retire delivery: {after_right:?})"
    );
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

/// A CONNECT with Will Flag 1 and Will QoS 2 (beyond the profile), with the
/// property bytes `properties`.
fn will_qos_2_connect(properties: &[u8]) -> Vec<u8> {
    let mut body = connect_v5(0x02 | 0x04 | 0x10, properties, b"will-qos-2")[2..].to_vec();
    body.push(0);
    bytes_field(b"w/t", &mut body);
    bytes_field(b"gone", &mut body);
    packet(0x10, &body)
}

/// MQTT-4.13.2-1, each refusal by a reason of 0x80 or more that a client can
/// cause: a CONNACK 0x83 (a Will Delay Interval, outside the profile), the
/// same refusal with no room for its five bytes (Maximum Packet Size 4), a
/// DISCONNECT 0x81 and 0x82 to a connected client, and a CONNACK 0x97 (a
/// session that cannot be opened with the Will table full), written and
/// suppressed the same way. Every server DISCONNECT has
/// four bytes, fewer than a success CONNACK, so no Maximum Packet Size
/// suppresses one on a connection that got its CONNACK.
#[test]
fn a_connack_refusal_closes_the_connection() {
    /// A level-5 CONNECT of `client_id` with a Will, a Session Expiry
    /// Interval of 300 s and the further property bytes `extra`.
    fn will_connect(client_id: &[u8], extra: &[u8]) -> Vec<u8> {
        let mut properties = EXPIRY_300.to_vec();
        properties.extend_from_slice(extra);
        let mut body = Vec::new();
        bytes_field(b"MQTT", &mut body);
        body.extend_from_slice(&[V5, 0x02 | 0x04 | 0x08, 0, 60]);
        varint(properties.len(), &mut body);
        body.extend_from_slice(&properties);
        bytes_field(client_id, &mut body);
        body.push(0);
        bytes_field(b"w/t", &mut body);
        bytes_field(b"gone", &mut body);
        packet(0x10, &body)
    }

    const WILLS: usize = 8;

    /// A broker that holds at most `WILLS` Wills.
    fn broker_for_wills() -> Broker {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-pending-wire-wills-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let conf = dir.join("broker.conf");
        std::fs::write(&conf, format!("mqttiumd_max_wills {WILLS}\n")).expect("broker.conf");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "-c",
            conf.to_str().unwrap(),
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
        Broker { child, addr, dir }
    }

    /// Fills the broker's table of Will intents to its bound with sessions
    /// that each connect with a Will and stay connected (returned, to be
    /// held): the next CONNECT with a Will cannot open its session, which the
    /// store refuses for want of room: Quota exceeded (0x97).
    fn will_table_full(broker: &Broker) -> Vec<Client> {
        (0..WILLS)
            .map(|index| {
                let mut client = Client::open(broker);
                client.send(&will_connect(format!("will-{index}").as_bytes(), &[]));
                let read = client.read();
                assert!(
                    is_success(&read),
                    "conformance-guard: will-stored ({index}: {read:02x?})"
                );
                client
            })
            .collect()
    }

    // A Will QoS 2 is accepted, as Will QoS 0 and 2 are; a Will Delay
    // Interval (outside the profile) is the refusal. A CONNECT whose Will
    // has a Will Delay Interval, with the property bytes `properties`.
    let will_delay_connect = |properties: &[u8]| {
        let mut body = connect_v5(0x02 | 0x04 | 0x08, properties, b"will-delay")[2..].to_vec();
        body.extend_from_slice(&[5, 0x18, 0, 0, 0, 10]);
        bytes_field(b"w/t", &mut body);
        bytes_field(b"gone", &mut body);
        packet(0x10, &body)
    };
    // The control: a Will QoS 2 CONNECT is no refusal (MQTT-3.1.2-12).
    let (control, _) = refusal_within(&will_qos_2_connect(&[]), None);
    assert!(
        control
            .first()
            .is_some_and(|r| reason_of(r) == Some((0x20, 0))),
        "conformance-guard: will-qos-2-accepted ({control:02x?})"
    );
    let connect = connect_v5(0x02, &[], b"refused-after-connack");
    for (stimulus, refused, expected) in [
        (will_delay_connect(&[]), None, Some((0x20, 0x83))),
        (will_delay_connect(&[0x27, 0, 0, 0, 4]), None, None),
        (
            connect.clone(),
            Some(subscribe_request(V5, 1, b"e/t", 0xc0)),
            Some((0xe0, 0x81)),
        ),
        (
            connect,
            Some(subscribe_request(V5, 1, b"e/t", 0x03)),
            Some((0xe0, 0x82)),
        ),
    ] {
        let (read, closed) = refusal_within(&stimulus, refused.as_deref());
        assert!(
            read.iter()
                .all(|r| expected.is_some_and(|e| reason_of(r) == Some(e))),
            "conformance-guard: refusal-reason ({expected:02x?} expected: {read:02x?})"
        );
        assert!(
            read.len() == usize::from(expected.is_some()) && closed,
            "conformance-assert: refusal-connack-closes (refusal {expected:02x?}: read {read:02x?}, closed {closed}, within {REFUSAL_BOUND:?} of the refused packet)"
        );
    }
    // The refusal decided when the session is opened, 0x97, written and
    // suppressed (Maximum Packet Size 4, below the CONNACK's five bytes).
    let broker = broker_for_wills();
    let _held = will_table_full(&broker);
    let mut kept = Vec::new();
    for (client_id, extra, expected) in [
        (&b"one-will-too-many"[..], &[][..], Some(vec![0, 0x97, 0])),
        (
            &b"one-will-too-many-small"[..],
            &[0x27, 0, 0, 0, 4][..],
            None,
        ),
    ] {
        let deadline = Instant::now() + REFUSAL_BOUND;
        let mut client = Client::open(&broker);
        client.send(&will_connect(client_id, extra));
        let (read, closed) = client.until_closed(deadline);
        assert!(
            read.iter().all(|r| expected
                .as_ref()
                .is_some_and(|e| *r == Read1::Packet(0x20, e.clone()))),
            "conformance-guard: refusal-at-session-open ({expected:02x?} expected: {read:02x?})"
        );
        if !(read.len() == usize::from(expected.is_some()) && closed) {
            kept.push((expected, read));
        }
    }
    assert!(
        kept.is_empty(),
        "conformance-assert: refusal-at-session-open-connack-closes (not closed within {REFUSAL_BOUND:?} of the CONNECT: {kept:02x?})"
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

/// Publications held outstanding together: QoS 1 and QoS 2, each on a topic
/// the subscriber holds at that QoS.
const OUTSTANDING: [(&[u8], u8, &[u8]); 4] = [
    (b"pi/1", 1, b"one"),
    (b"pi/2", 2, b"two"),
    (b"pi/1", 1, b"three"),
    (b"pi/2", 2, b"four"),
];

/// Subscribes `subscriber` at `level` to `pi/1` at QoS 1 and `pi/2` at
/// QoS 2, publishes `OUTSTANDING`, and reads its deliveries answering none,
/// so that every identifier is in use at once: (first byte, identifier,
/// payload) of each, in the order read.
fn outstanding_deliveries(
    broker: &Broker,
    subscriber: &mut Client,
    level: u8,
) -> Vec<(u8, u16, Vec<u8>)> {
    subscribe(subscriber, level, 1, b"pi/1", 1, 1);
    subscribe(subscriber, level, 2, b"pi/2", 2, 2);
    let mut publisher = connected(broker, V5, b"identifiers-publisher");
    for (id, (topic, qos, payload)) in (1..).zip(OUTSTANDING) {
        publish_at(&mut publisher, qos, id, topic, payload);
    }
    OUTSTANDING
        .iter()
        .map(|_| {
            let read = unanswered(subscriber, level);
            let id = read.packet_id.expect("conformance-guard: qos-1-or-2");
            (read.first, id, read.payload)
        })
        .collect()
}

fn all_distinct(ids: &[u16]) -> bool {
    ids.iter().collect::<BTreeSet<_>>().len() == ids.len()
}

#[test]
fn outgoing_identifiers_are_non_zero_and_unused() {
    // From memory, then from the store.
    for kept in [false, true] {
        let broker = Broker::start();
        let subscriber = |client_id: &[u8]| {
            if kept {
                session(&broker, 0x02, client_id).0
            } else {
                connected(&broker, V5, client_id)
            }
        };
        let mut mixed_subscriber = subscriber(b"identifiers");
        let sent = outstanding_deliveries(&broker, &mut mixed_subscriber, V5);
        let ids: Vec<u16> = sent.iter().map(|(_, id, _)| *id).collect();
        // Two consecutive unacknowledged QoS 1 deliveries with no QoS 2 between
        // them: catches an allocator that advances QoS 1 only on a QoS 2 send.
        let mut qos1_subscriber = subscriber(b"identifiers-qos1");
        subscribe(&mut qos1_subscriber, V5, 1, b"pi/q1", 1, 1);
        let mut qos1_publisher = connected(&broker, V5, b"identifiers-qos1-publisher");
        publish_at(&mut qos1_publisher, 1, 1, b"pi/q1", b"first");
        publish_at(&mut qos1_publisher, 1, 2, b"pi/q1", b"second");
        let qos1 = [
            unanswered(&mut qos1_subscriber, V5),
            unanswered(&mut qos1_subscriber, V5),
        ];
        assert!(
            qos1.iter().all(|d| (d.first >> 1) & 3 == 1) && qos1[0].payload != qos1[1].payload,
            "conformance-guard: consecutive-qos1-deliveries ({qos1:?})"
        );
        let qos1_ids: Vec<u16> = qos1
            .iter()
            .map(|d| d.packet_id.expect("conformance-guard: qos1-packet-id"))
            .collect();
        assert!(
            ids.iter().chain(&qos1_ids).all(|id| *id != 0),
            "conformance-assert: identifiers-non-zero (mixed {sent:02x?}, qos1 {qos1_ids:?})"
        );
        assert!(
            all_distinct(&ids) && all_distinct(&qos1_ids),
            "conformance-assert: identifiers-unused (mixed {sent:02x?}, qos1 {qos1_ids:?})"
        );
    }
}

#[test]
fn legacy_outgoing_identifiers_are_non_zero_and_unused() {
    let broker = Broker::start();
    // A persistent level-4 session, so that the deliveries left unanswered
    // are sent again on resume, each with DUP 1 and its first identifier.
    let (mut subscriber, _) = legacy_session(&broker, b"identifiers-legacy");
    let sent = outstanding_deliveries(&broker, &mut subscriber, V311);
    let ids: Vec<u16> = sent.iter().map(|(_, id, _)| *id).collect();
    assert!(
        ids.iter().all(|id| *id != 0),
        "conformance-assert: legacy-identifiers-non-zero ({sent:02x?})"
    );
    // Each header carries the QoS its message was published and granted at.
    let at_its_qos = |first: u8, payload: &[u8]| {
        OUTSTANDING
            .iter()
            .any(|(_, qos, sent)| *sent == payload && (first >> 1) & 3 == *qos)
    };
    assert!(
        sent.iter()
            .all(|(first, _, payload)| first & 0x08 == 0 && at_its_qos(*first, payload))
            && all_distinct(&ids),
        "conformance-assert: legacy-identifiers-unused (first sends {sent:02x?})"
    );
    drop(subscriber);
    std::thread::sleep(Duration::from_millis(300));
    let (mut resumed, present) = legacy_session(&broker, b"identifiers-legacy");
    assert!(present, "conformance-guard: resumed");
    // Each message is sent again once, under its own identifier: compared
    // payload by payload.
    let replays: BTreeMap<Vec<u8>, (u8, u16)> = OUTSTANDING
        .iter()
        .map(|_| {
            let read = unanswered(&mut resumed, V311);
            (read.payload, (read.first, read.packet_id.unwrap_or(0)))
        })
        .collect();
    assert!(
        replays.len() == sent.len()
            && sent.iter().all(|(_, id, payload)| {
                replays.get(payload).is_some_and(|(first, again)| {
                    first & 0x08 != 0 && at_its_qos(*first, payload) && again == id
                })
            }),
        "conformance-assert: legacy-identifiers-unused (first sends {sent:02x?}, replays {replays:02x?})"
    );
}

/// Subscribes `held` and `mk/x`, unsubscribes `removed`: the UNSUBACK, then
/// the first delivery after publications on `published` and `mk/x`, plus the
/// live client and publisher so exact-match removal can follow on the same session.
fn unsubscribe_exact_with(
    level: u8,
    held: &[u8],
    removed: &[u8],
    published: &[u8],
) -> (Read1, Forwarded, Client, Client, Broker) {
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
    let first = forwarded(&mut client, level);
    (unsuback, first, client, publisher, broker)
}

#[test]
fn an_unsubscribe_filter_is_compared_character_by_character() {
    // Both non-matching directions: a concrete UNSUBSCRIBE filter does not
    // remove a held wildcard filter, and a wildcard UNSUBSCRIBE filter does
    // not remove a held concrete one.
    for (held, removed, published) in [
        (&b"uc/+"[..], &b"uc/t"[..], &b"uc/t"[..]),
        (b"uc/a", b"uc/+", b"uc/a"),
    ] {
        let (unsuback, first, mut client, mut publisher, _broker) =
            unsubscribe_exact_with(V5, held, removed, published);
        assert!(
            unsuback == Read1::Packet(0xb0, vec![0, 3, 0, 0x11]) && first.topic == published,
            "conformance-assert: unsubscribe-exact-match ({unsuback:02x?}, first delivery on {:?})",
            String::from_utf8_lossy(&first.topic)
        );
        // Drain the marker from the non-matching check, then unsubscribe the
        // exact held filter, require success (0x00), and verify routing stops.
        let _marker = forwarded(&mut client, V5);
        let mut exact_body = 4u16.to_be_bytes().to_vec();
        exact_body.push(0);
        bytes_field(held, &mut exact_body);
        client.send(&packet(0xa2, &exact_body));
        let exact_unsuback = client.read();
        publisher.send(&publish(V5, 0, 0, published, &[], b"removed"));
        marker(&mut publisher, V5, b"mk/x");
        let after_exact = forwarded(&mut client, V5);
        assert!(
            exact_unsuback == Read1::Packet(0xb0, vec![0, 4, 0, 0x00])
                && after_exact.topic == b"mk/x",
            "conformance-assert: unsubscribe-exact-match (exact remove of {:?}: unsuback {exact_unsuback:02x?}, after {after_exact:?})",
            String::from_utf8_lossy(held)
        );
    }
}

#[test]
fn a_legacy_unsubscribe_filter_is_compared_character_by_character() {
    for (held, removed, published) in [
        (&b"uc/+"[..], &b"uc/t"[..], &b"uc/t"[..]),
        (b"uc/a", b"uc/+", b"uc/a"),
    ] {
        let (unsuback, first, mut client, mut publisher, _broker) =
            unsubscribe_exact_with(V311, held, removed, published);
        assert!(
            unsuback == Read1::Packet(0xb0, vec![0, 3]) && first.topic == published,
            "conformance-assert: legacy-unsubscribe-exact-match ({unsuback:02x?}, first delivery on {:?})",
            String::from_utf8_lossy(&first.topic)
        );
        let _marker = forwarded(&mut client, V311);
        let mut exact_body = 4u16.to_be_bytes().to_vec();
        bytes_field(held, &mut exact_body);
        client.send(&packet(0xa2, &exact_body));
        let exact_unsuback = client.read();
        publisher.send(&publish(V5, 0, 0, published, &[], b"removed"));
        marker(&mut publisher, V5, b"mk/x");
        let after_exact = forwarded(&mut client, V311);
        assert!(
            exact_unsuback == Read1::Packet(0xb0, vec![0, 4]) && after_exact.topic == b"mk/x",
            "conformance-assert: legacy-unsubscribe-exact-match (exact remove of {:?}: unsuback {exact_unsuback:02x?}, after {after_exact:?})",
            String::from_utf8_lossy(held)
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

/// The first byte of the delivery of a publication at `qos` on `q/t` to a
/// subscriber at `level` subscribed to `filters` (filter, options).
fn delivered_first(level: u8, filters: &[(&[u8], u8)], qos: u8) -> u8 {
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
        publish_at(&mut publisher, qos, 1, b"q/t", b"q");
    }
    forwarded(&mut subscriber, level).first
}

/// (publication QoS, granted QoS, their minimum): a grant below the
/// publication at QoS 0 and at QoS 1, then a publication below the grant.
const MINIMUM_QOS: [(u8, u8, u8); 3] = [(1, 0, 0), (2, 1, 1), (1, 2, 1)];

#[test]
fn a_delivery_has_the_minimum_of_the_publication_and_subscription_qos() {
    for (publication, granted, minimum) in MINIMUM_QOS {
        let first = delivered_first(V5, &[(b"q/t", granted)], publication);
        assert!(
            (first >> 1) & 3 == minimum,
            "conformance-assert: delivered-qos-minimum (QoS {publication} to a grant of {granted}: {first:02x})"
        );
    }
    let first = delivered_first(V5, &[(b"q/t", 2)], 0);
    assert!(
        first & 6 == 0,
        "conformance-assert: delivered-qos-minimum-publication ({first:02x})"
    );
}

#[test]
fn a_legacy_delivery_has_the_minimum_of_the_publication_and_subscription_qos() {
    for (publication, granted, minimum) in MINIMUM_QOS {
        let first = delivered_first(V311, &[(b"q/t", granted)], publication);
        assert!(
            (first >> 1) & 3 == minimum,
            "conformance-assert: legacy-delivered-qos-minimum (QoS {publication} to a grant of {granted}: {first:02x})"
        );
    }
    let first = delivered_first(V311, &[(b"q/t", 2)], 0);
    assert!(
        first & 6 == 0,
        "conformance-assert: legacy-delivered-qos-minimum-publication ({first:02x})"
    );
}

/// Subscribes `filters` plus a fence `q/m` (QoS 0), publishes on `q/t` at
/// `pub_qos` (1 or 2), and drains every copy delivered on `q/t` across
/// marker rounds (waiting six rounds after the first copy arrives).
/// Returns `(delivered_qos, payload)` for every copy seen on `q/t`.
fn deliveries_for_filters(level: u8, filters: &[(&[u8], u8)], pub_qos: u8) -> Vec<(u8, Vec<u8>)> {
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
    subscribe(
        &mut subscriber,
        level,
        filters.len() as u16 + 1,
        b"q/m",
        0,
        0,
    );
    let mut publisher = connected(&broker, V5, b"qos-publisher");
    publish_at(&mut publisher, pub_qos, 1, b"q/t", b"q");
    deliveries_within_markers(
        &mut subscriber,
        &mut publisher,
        level,
        b"q/m",
        |read| read.iter().any(|r| r.topic == b"q/t"),
        6,
    )
    .into_iter()
    .filter(|read| read.topic == b"q/t")
    .map(|read| ((read.first >> 1) & 3, read.payload))
    .collect()
}

#[test]
fn an_identical_subscription_replaces_the_existing_one() {
    let copies = deliveries_for_filters(V5, &[(b"q/t", 1), (b"q/t", 0)], 1);
    assert!(
        copies == [(0u8, b"q".to_vec())],
        "conformance-assert: subscription-replaced (expected one QoS 0 copy, got {copies:?})"
    );
}

/// Two overlapping filters, `q/+` and `q/t`, by their granted QoS, and the
/// maximum of the two: grants 0 and 1, then 0 and 2, in both orders.
const OVERLAPS: [(u8, u8, u8); 4] = [(1, 0, 1), (0, 1, 1), (2, 0, 2), (0, 2, 2)];

#[test]
fn overlapping_subscriptions_deliver_at_their_maximum_qos() {
    // A QoS 2 publication: at least one copy at the maximum, none above.
    for (wide, exact, maximum) in OVERLAPS {
        let copies = deliveries_for_filters(V5, &[(b"q/+", wide), (b"q/t", exact)], 2);
        assert!(
            copies.iter().any(|(q, _)| *q == maximum) && copies.iter().all(|(q, _)| *q <= maximum),
            "conformance-assert: overlap-maximum-qos (q/+ at {wide}, q/t at {exact}: {copies:?})"
        );
    }
}

#[test]
fn legacy_overlapping_subscriptions_deliver_at_their_maximum_qos() {
    for (wide, exact, maximum) in OVERLAPS {
        let copies = deliveries_for_filters(V311, &[(b"q/+", wide), (b"q/t", exact)], 2);
        assert!(
            copies.iter().any(|(q, _)| *q == maximum) && copies.iter().all(|(q, _)| *q <= maximum),
            "conformance-assert: legacy-overlap-maximum-qos (q/+ at {wide}, q/t at {exact}: {copies:?})"
        );
    }
}

/// Payloads `subscriber` reads on topics other than `markers` while
/// `publisher` sends up to 40 QoS 0 markers 50 ms apart, stopping
/// `extra` rounds after every payload of `wanted` was seen.
fn payloads_within_markers(
    subscriber: &mut Client,
    publisher: &mut Client,
    markers: &[u8],
    wanted: &[&[u8]],
    extra: usize,
) -> Vec<Vec<u8>> {
    deliveries_within_markers(
        subscriber,
        publisher,
        V5,
        markers,
        |read| wanted.iter().all(|w| read.iter().any(|r| r.payload == *w)),
        extra,
    )
    .into_iter()
    .map(|read| read.payload)
    .collect()
}

/// The deliveries `subscriber` at `level` reads on topics other than
/// `markers` while `publisher` sends up to 40 QoS 0 markers 50 ms apart,
/// stopping `extra` rounds after `done` holds of them. A QoS 1 or 2
/// publication waits for its commit and may follow a QoS 0 marker sent
/// after it on another topic: one marker is no fence.
fn deliveries_within_markers(
    subscriber: &mut Client,
    publisher: &mut Client,
    level: u8,
    markers: &[u8],
    done: impl Fn(&[Forwarded]) -> bool,
    extra: usize,
) -> Vec<Forwarded> {
    let mut deliveries = Vec::new();
    let mut after = None;
    for _ in 0..40 {
        deliveries.extend(marker_round(subscriber, publisher, level, markers, true));
        if after.is_none() && done(&deliveries) {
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
    deliveries
}

/// One SUBSCRIBE requests each QoS, and a filter the broker cannot store:
/// 201 levels of `+` then `#`, one more than the broker serves, which the
/// topic of 200 slashes would match. Each SUBACK code
/// is compared with what a QoS 2 publication on its topic then gives: a
/// delivery at the QoS granted, or none for a failed subscription.
#[test]
fn a_suback_code_is_the_qos_granted() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"granted");
    let unstorable = [&b"+/".repeat(201)[..], b"#"].concat();
    let unstorable_topic = vec![b'/'; 200];
    let requests: [(&[u8], u8, &[u8]); 4] = [
        (b"gq/2", 2, b"gq/2"),
        (b"gq/1", 1, b"gq/1"),
        (b"gq/0", 0, b"gq/0"),
        (&unstorable, 1, &unstorable_topic),
    ];
    let mut body = vec![0, 1, 0];
    for (filter, qos, _) in requests {
        bytes_field(filter, &mut body);
        body.push(qos);
    }
    subscriber.send(&packet(0x82, &body));
    let suback = subscriber.read();
    let codes = match &suback {
        Read1::Packet(0x90, body) if body.len() == 3 + requests.len() => body[3..].to_vec(),
        _ => panic!("conformance-guard: suback ({suback:02x?})"),
    };
    subscribe(&mut subscriber, V5, 2, b"gq/m", 0, 0);
    let mut publisher = connected(&broker, V5, b"granted-publisher");
    for (id, (_, _, topic)) in (1..).zip(requests) {
        publish_completed(&mut publisher, id, topic, b"q");
    }
    let granted = codes.iter().filter(|code| **code < 0x80).count();
    let deliveries = deliveries_within_markers(
        &mut subscriber,
        &mut publisher,
        V5,
        b"gq/m",
        |read| read.len() >= granted,
        2,
    );
    let delivered: Vec<Option<u8>> = requests
        .iter()
        .map(|(_, _, topic)| {
            deliveries
                .iter()
                .find(|read| read.topic == *topic)
                .map(|read| (read.first >> 1) & 3)
        })
        .collect();
    assert!(
        codes.iter().zip(&delivered).all(|(code, qos)| match qos {
            Some(qos) => code == qos,
            None => *code >= 0x80,
        }),
        "conformance-assert: suback-code-is-granted-qos (codes {codes:02x?}, delivered at QoS {delivered:?})"
    );
}

/// MQTT-3.1.2-6: a CONNECT with Clean Start 0 and a ClientID that no session
/// has is accepted with Session Present 0, creating a real usable session
/// whose subscription survives disconnect and routes offline and live messages.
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
    subscribe(&mut client, V5, 1, b"cs0/t", 1, 1);
    subscribe(&mut client, V5, 2, b"cs0/m", 0, 0);
    client.send(&[0xe0, 0]);
    assert_eq!(
        client.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"cs0-pub");
    publish_acknowledged(&mut publisher, V5, 1, b"cs0/t", &[], b"queued");
    let (mut again, present) = session(&broker, 0x00, b"cs0-new");
    publish_acknowledged(&mut publisher, V5, 2, b"cs0/t", &[], b"live");
    let got = payloads_within_markers(
        &mut again,
        &mut publisher,
        b"cs0/m",
        &[b"queued", b"live"],
        2,
    );
    assert!(
        present && got.iter().any(|p| p == b"queued") && got.iter().any(|p| p == b"live"),
        "conformance-assert: new-session-created (present {present}, routed {got:?})"
    );
}

#[test]
fn clean_start_is_processed_both_ways() {
    let broker = Broker::start();
    let (mut first, _) = session(&broker, 0x02, b"processed");
    subscribe(&mut first, V5, 1, b"cs/t", 1, 1);
    subscribe(&mut first, V5, 2, b"cs/m", 0, 0);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"cs-pub");
    publish_acknowledged(&mut publisher, V5, 1, b"cs/t", &[], b"held-1");
    // Clean Start 0: resumes the session, keeping its subscription and queued delivery.
    let (mut second, resumed) = session(&broker, 0x00, b"processed");
    let got_resumed = if resumed {
        payloads_within_markers(&mut second, &mut publisher, b"cs/m", &[b"held-1"], 2)
    } else {
        Vec::new()
    };
    second.send(&[0xe0, 0]);
    assert_eq!(
        second.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    // Queue another delivery while offline, then reconnect with Clean Start 1:
    // the old subscription and queued delivery must both be discarded.
    publish_acknowledged(&mut publisher, V5, 2, b"cs/t", &[], b"held-2");
    let (mut third, replaced) = session(&broker, 0x02, b"processed");
    subscribe(&mut third, V5, 3, b"cs/m2", 0, 0);
    publish_acknowledged(&mut publisher, V5, 3, b"cs/t", &[], b"after-clean");
    let leaked = payloads_within_markers(&mut third, &mut publisher, b"cs/m2", &[b"never"], 0);
    let after = store_until(&broker, b"processed", |v| {
        !v.routes.iter().any(|r| r == b"cs/t") && v.owed.is_empty()
    });
    assert!(
        resumed
            && got_resumed == [b"held-1".to_vec()]
            && !replaced
            && leaked.is_empty()
            && !after.routes.iter().any(|r| r == b"cs/t")
            && after.owed.is_empty(),
        "conformance-assert: clean-start-processed (CS0 resumed {resumed} got {got_resumed:?}; CS1 present {replaced}, leaked {leaked:?}, store {after:?})"
    );
}

/// A publisher at QoS `qos` sends two PUBLISHes of identifier 5 on `ri/t`,
/// the second after the first exchange completed: the answer to the second,
/// and the payloads the subscriber reads up to the marker.
fn identifier_reused(qos: u8, client_id: &[u8]) -> (Read1, Vec<Vec<u8>>) {
    identifier_reused_with_dup(V5, qos, client_id, false)
}

/// As `identifier_reused`, the publisher at `level` and the reused PUBLISH
/// sent with DUP `dup`.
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
    // "Irrespective of the setting of its DUP flag": with DUP 0, then DUP 1.
    for dup in [false, true] {
        let (answer, payloads) = identifier_reused_with_dup(V5, 1, b"reuse-1", dup);
        assert!(
            answer == Read1::Packet(0x40, vec![0, 5])
                && payloads == [b"one".to_vec(), b"two".to_vec()],
            "conformance-assert: qos1-reuse-is-new (DUP {dup}: {answer:02x?}, {payloads:?})"
        );
    }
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
    // Two repeats before the PUBREL, each to be answered by its own PUBREC.
    let mut again = publish(V5, 2, 7, b"rs/t", &[], b"once");
    again[0] |= 0x08;
    let answers: Vec<Read1> = (0..2)
        .map(|_| {
            publisher.send(&again);
            publisher.read()
        })
        .collect();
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
        answers
            .iter()
            .all(|answer| *answer == Read1::Packet(0x50, vec![0, 7]))
            && complete == Read1::Packet(0x70, vec![0, 7])
            && payloads == [b"once".to_vec()],
        "conformance-assert: resent-qos2-pubrec-only ({answers:02x?}, {complete:02x?}, {payloads:?})"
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
    let clients: [&[u8]; 2] = [b"legacy-offline-a", b"legacy-offline-b"];
    for client_id in clients {
        let (mut first, _) = legacy_session(&broker, client_id);
        subscribe(&mut first, V311, 1, b"lo/t", 1, 1);
        first.send(&[0xe0, 0]);
        assert_eq!(
            first.read(),
            Read1::Closed,
            "conformance-guard: disconnected"
        );
    }
    // Published and acknowledged over level 4; the level-5 publisher only
    // sends the markers after the reconnections.
    let mut legacy_publisher = connected(&broker, V311, b"legacy-offline-legacy-publisher");
    publish_acknowledged(&mut legacy_publisher, V311, 4, b"lo/t", &[], b"owed");
    let mut publisher = connected(&broker, V5, b"legacy-offline-publisher");
    // Before either reconnects, each session holds its own copy.
    let owed_by = |state: &DurableState| {
        clients.map(|client_id| session_of(state, client_id).map(|s| session_view(state, s).owed))
    };
    let expected = Some(vec![b"owed".to_vec()]);
    let owed = owed_by(&state_until(&broker, |state| {
        owed_by(state).iter().all(|owed| *owed == expected)
    }));
    assert!(
        owed.iter().all(|owed| *owed == expected),
        "conformance-assert: legacy-offline-session-gets-message (copies owed to the offline sessions {owed:?})"
    );
    for client_id in clients {
        let (mut second, present) = legacy_session(&broker, client_id);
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
            "conformance-assert: legacy-offline-session-gets-message ({:?} resumed without its copy)",
            String::from_utf8_lossy(client_id)
        );
    }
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
            "reused legacy QoS 1 identifier treated as new message (DUP {dup}: {answer:02x?}, {payloads:?})"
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
    // Clean Start 0 for a ClientId the broker has never seen: no session to
    // resume, and a success CONNACK all the same.
    let (_, unseen_present) = session(&broker, 0x00, b"resume-unseen");
    assert!(
        present && !unseen_present,
        "conformance-assert: stored-session-present-1 (stored session {present}, unseen ClientId {unseen_present})"
    );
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

/// A CONNECT with the connect `flags` and a PINGREQ in one write: the
/// client and the first `count` packets it reads.
fn connect_pipelined(
    broker: &Broker,
    flags: u8,
    client_id: &[u8],
    count: usize,
) -> (Client, Vec<Read1>) {
    let mut client = Client::open(broker);
    let mut bytes = connect_v5(flags, &EXPIRY_300, client_id);
    bytes.extend_from_slice(&[0xc0, 0]);
    client.send(&bytes);
    let read = (0..count).map(|_| client.read()).collect();
    (client, read)
}

#[test]
fn the_connack_comes_before_any_other_packet() {
    let broker = Broker::start();
    let (mut client, fresh) = connect_pipelined(&broker, 0x02, b"connack-first", 2);
    assert!(
        is_success(&fresh[0]) && fresh[1] == Read1::Packet(0xd0, vec![]),
        "conformance-assert: connack-first (new session: {fresh:02x?})"
    );
    // Then the same session resumed with a delivery queued while offline:
    // neither the PINGRESP nor that PUBLISH, in any order, precedes the
    // CONNACK.
    subscribe(&mut client, V5, 1, b"cf/t", 1, 1);
    client.send(&[0xe0, 0]);
    assert_eq!(
        client.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"connack-first-publisher");
    publish_acknowledged(&mut publisher, V5, 1, b"cf/t", &[], b"queued");
    let (_, resumed) = connect_pipelined(&broker, 0x00, b"connack-first", 3);
    assert!(
        is_success(&resumed[0])
            && resumed.contains(&Read1::Packet(0xd0, vec![]))
            && resumed[1..].iter().any(|read| {
                matches!(read, Read1::Packet(first, body)
                    if first >> 4 == 3 && decode_publish(V5, *first, body).payload == b"queued")
            }),
        "conformance-assert: connack-first (resumed session: {resumed:02x?})"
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
    /// Whether the session of a Session Expiry Interval of `expiry` seconds
    /// is present, and delivers a message published while it was absent, on
    /// a connection made after the first one closed; and how long after.
    fn kept(expiry: u32) -> (bool, bool, Duration) {
        let broker = Broker::start();
        let mut property = vec![0x11];
        property.extend_from_slice(&expiry.to_be_bytes());
        let connect = |flags: u8| {
            let mut client = Client::open(&broker);
            client.send(&connect_v5(flags, &property, b"kept-client"));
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
        let mut publisher = connected(&broker, V5, b"kept-publisher");
        let (mut first, present) = connect(0x02);
        assert!(!present, "conformance-guard: fresh-session");
        subscribe(&mut first, V5, 1, b"ke/t", 1, 1);
        // The network connection closes without DISCONNECT.
        let closed = Instant::now();
        drop(first);
        std::thread::sleep(Duration::from_millis(300));
        publish_acknowledged(&mut publisher, V5, 7, b"ke/t", &[], b"kept");
        let (mut second, present) = connect(0x00);
        let away = closed.elapsed();
        let delivered = subscribe_resumed(&mut second, V5, b"ke/marker", b"ke/t", b"kept")
            || delivered_within_markers(
                &mut second,
                &mut publisher,
                V5,
                b"ke/marker",
                b"ke/t",
                b"kept",
            );
        (present, delivered, away)
    }

    // A short interval, one of five minutes, and the one that never ends.
    for expiry in [2, 300, u32::MAX] {
        // A machine that took longer than the interval to come back proves
        // nothing: once more, five times at most.
        let within = (0..5)
            .map(|_| kept(expiry))
            .find(|(_, _, away)| away.as_secs() < u64::from(expiry));
        let Some((present, delivered, away)) = within else {
            panic!("conformance-guard: back-within-the-interval ({expiry} s)");
        };
        assert!(
            present && delivered,
            "conformance-assert: session-stored-after-close (Session Expiry Interval {expiry} s, back after {away:?}: Session Present {present}, stored message delivered {delivered})"
        );
    }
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
    let both = [b"long".to_vec(), b"short".to_vec()];
    let queued = store_until(&broker, b"expiry-client", |v| v.owed == both);
    assert!(
        queued.owed == both,
        "conformance-guard: both-copies-queued ({queued:?})"
    );
    // While the subscriber stays offline, the short copy and its charge go,
    // and the long copy stays queued.
    let swept = store_until(&broker, b"expiry-client", |v| v.owed == [b"long".to_vec()]);
    assert!(
        swept.owed == [b"long".to_vec()]
            && queued.payload_bytes.checked_sub(swept.payload_bytes) == Some(b"short".len() as u64)
            && queued.references.checked_sub(swept.references) == Some(1),
        "conformance-assert: expired-copy-deleted (offline, queued {queued:?}, then {swept:?})"
    );
    let (mut second, present) = session(&broker, 0x00, b"expiry-client");
    assert!(present, "conformance-guard: session-resumed");
    let read = forwarded(&mut second, V5);
    // The expired copy is neither first nor later: forty markers on the
    // same topic, and no "short" among what comes before them.
    let later = read.payload != b"long"
        || delivered_within_markers(&mut second, &mut publisher, V5, b"mx/t", b"mx/t", b"short");
    let after = store_until(&broker, b"expiry-client", |v| {
        v.owed.is_empty() && v.outbound.is_empty() && v.payload_bytes == 0 && v.references == 0
    });
    assert!(
        read.payload == b"long"
            && !later
            && after.owed.is_empty()
            && after.outbound.is_empty()
            && after.payload_bytes == 0
            && after.references == 0,
        "conformance-assert: expired-copy-deleted (first delivery {:?}, short read later: {later}, store after: {after:?})",
        String::from_utf8_lossy(&read.payload)
    );
}

/// MQTT-3.3.2-6: copies held for an offline session, published with a
/// Message Expiry Interval of 600 s and of 10 s, are each delivered with
/// their own interval minus the whole seconds they waited, bounded from the
/// client's own clock. Held about 0.3 s, then about 2.3 s, they are due with
/// 600 and 10, then with about 598 and 8: a fixed decrement, none, or one
/// taken from 600 whatever the interval received, misses one of them.
#[test]
fn a_held_copy_is_delivered_with_its_remaining_message_expiry() {
    const HELD: [(u32, &[u8]); 2] = [(600, b"long"), (10, b"short")];
    for hold in [Duration::from_millis(300), Duration::from_millis(2300)] {
        let broker = Broker::start();
        let (mut first, _) = session(&broker, 0x02, b"remaining-client");
        subscribe(&mut first, V5, 1, b"rx/t", 1, 1);
        drop(first);
        std::thread::sleep(Duration::from_millis(300));
        let mut publisher = connected(&broker, V5, b"remaining-publisher");
        let sent = Instant::now();
        for (id, (interval, payload)) in (1..).zip(HELD) {
            let mut expiry = vec![0x02];
            expiry.extend_from_slice(&interval.to_be_bytes());
            publish_acknowledged(&mut publisher, V5, id, b"rx/t", &expiry, payload);
        }
        let acknowledged = Instant::now();
        std::thread::sleep(hold);
        let reconnected = Instant::now();
        let (mut second, present) = session(&broker, 0x00, b"remaining-client");
        assert!(present, "conformance-guard: session-resumed");
        let reads: Vec<Forwarded> = HELD.iter().map(|_| forwarded(&mut second, V5)).collect();
        let received = Instant::now();
        // The broker took each message between `sent` and `acknowledged`,
        // and wrote each copy between `reconnected` and `received`.
        let least = (reconnected - acknowledged).as_secs() as u32;
        let most = (received - sent).as_secs() as u32;
        for (interval, payload) in HELD {
            let Some(read) = reads.iter().find(|read| read.payload == payload) else {
                panic!("conformance-guard: delivered ({reads:02x?})");
            };
            let due = interval.saturating_sub(most)..=interval - least;
            let remaining = read
                .properties
                .iter()
                .find(|(id, _)| *id == 0x02)
                .map(|(_, value)| u32::from_be_bytes([value[0], value[1], value[2], value[3]]));
            assert!(
                remaining.is_some_and(|seconds| due.contains(&seconds)),
                "conformance-assert: message-expiry-decremented (published with {interval}, sent with {remaining:?} after a hold of {hold:?}, due {due:?})"
            );
        }
    }
}

/// While a client has a message to acknowledge and takes one at a time, two
/// more wait for it, with a Message Expiry Interval of 1 s and of 600 s. When it
/// acknowledges 2.3 s later, the first of the two is never sent, and the other
/// goes with what is left of its interval.
#[test]
fn a_message_that_waits_for_the_receive_maximum_expires_there() {
    for (qos, session) in [1, 2]
        .into_iter()
        .flat_map(|qos| sessions().map(|s| (qos, s)))
    {
        let broker = Broker::start();
        let mut subscriber = receive_maximum_subscriber(&broker, 1, b"rm-expiry", session);
        let mut publisher = connected(&broker, V5, b"rm-expiry-publisher");
        publish_at(&mut publisher, qos, 1, b"rm/t", b"first");
        let first = unanswered(&mut subscriber, V5);
        assert_eq!(first.payload, b"first", "first of all");
        let sent = Instant::now();
        for (id, interval, payload) in [(2, 1_u32, &b"short"[..]), (3, 600, b"long")] {
            let mut expiry = vec![0x02];
            expiry.extend_from_slice(&interval.to_be_bytes());
            publish_acknowledged(&mut publisher, V5, id, b"rm/t", &expiry, payload);
        }
        let taken = Instant::now();
        std::thread::sleep(Duration::from_millis(2300));
        let least = taken.elapsed().as_secs() as u32;
        let id = first.packet_id.unwrap().to_be_bytes();
        if qos == 1 {
            subscriber.send(&packet(0x40, &id));
        } else {
            subscriber.send(&packet(0x50, &id));
            let read = subscriber.read();
            assert!(
                matches!(&read, Read1::Packet(0x62, rel) if rel[..2] == id),
                "a PUBREL ({read:02x?})"
            );
            subscriber.send(&packet(0x70, &id));
        }
        let read = forwarded(&mut subscriber, V5);
        let most = sent.elapsed().as_secs() as u32;
        let left = (read.properties.iter())
            .find(|(id, _)| *id == 0x02)
            .map(|(_, value)| u32::from_be_bytes([value[0], value[1], value[2], value[3]]));
        assert!(
            read.payload == b"long"
                && left.is_some_and(|s| (600 - most..=600 - least).contains(&s)),
            "QoS {qos}, session {session:02x?}: {:?} with {left:?} s left",
            String::from_utf8_lossy(&read.payload)
        );
        // The place of the one that expired is free: another message goes.
        publish_at(&mut publisher, 1, 4, b"rm/t", b"last");
        assert_eq!(forwarded(&mut subscriber, V5).payload, b"last");
    }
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

/// MQTT-4.3.3-13: a QoS 2 inbound message whose Message Expiry Interval passes
/// and is actually applied by the store (its queued delivery for a
/// subscriber that stays offline is deleted, that of an unexpired message
/// is not) still completes its QoS 2 handshake with PUBCOMP when PUBREL
/// arrives, alongside the unexpired control exchange.
#[test]
fn a_qos2_pubrel_after_message_expiry_still_gets_pubcomp() {
    let broker = Broker::start();
    let (mut subscriber, _) = session(&broker, 0x02, b"exp-q2-sub");
    subscribe(&mut subscriber, V5, 1, b"ex2/t", 1, 1);
    subscriber.send(&[0xe0, 0]);
    assert_eq!(
        subscriber.read(),
        Read1::Closed,
        "conformance-guard: sub-disconnected"
    );
    let mut publisher = connected(&broker, V5, b"exp-q2-pub");
    // Message 7 expires after 1 s; message 8 (unexpired control) after 600 s.
    publisher.send(&publish(
        V5,
        2,
        7,
        b"ex2/t",
        &[0x02, 0, 0, 0, 1],
        b"expired",
    ));
    let rec7 = publisher.read();
    assert!(
        matches!(&rec7, Read1::Packet(0x50, body) if body.len() >= 2 && body[..2] == [0, 7] && (body.len() == 2 || body[2] == 0)),
        "conformance-guard: pubrec-expired ({rec7:02x?})"
    );
    publisher.send(&publish(
        V5,
        2,
        8,
        b"ex2/t",
        &[0x02, 0, 0, 0x02, 0x58],
        b"fresh",
    ));
    let rec8 = publisher.read();
    assert!(
        matches!(&rec8, Read1::Packet(0x50, body) if body.len() >= 2 && body[..2] == [0, 8] && (body.len() == 2 || body[2] == 0)),
        "conformance-guard: pubrec-fresh ({rec8:02x?})"
    );
    let both = [b"expired".to_vec(), b"fresh".to_vec()];
    let queued = store_until(&broker, b"exp-q2-sub", |v| v.owed == both);
    let inbound_both = store_until(&broker, b"exp-q2-pub", |v| v.inbound == [7, 8]);
    assert!(
        queued.owed == both && inbound_both.inbound == [7, 8],
        "conformance-guard: both-admitted (sub {queued:?}, pub {inbound_both:?})"
    );
    let swept = store_until(&broker, b"exp-q2-sub", |v| v.owed == [b"fresh".to_vec()]);
    assert!(
        swept.owed == [b"fresh".to_vec()],
        "conformance-guard: message-actually-expired (the offline subscriber's store {swept:?})"
    );
    // Unexpired control (8): PUBREL -> successful PUBCOMP.
    publisher.send(&packet(0x62, &8u16.to_be_bytes()));
    let comp8 = publisher.read();
    assert!(
        matches!(&comp8, Read1::Packet(0x70, body) if body.len() >= 2 && body[..2] == [0, 8] && (body.len() == 2 || body[2] == 0)),
        "conformance-guard: unexpired-pubcomp ({comp8:02x?})"
    );
    // Expired exchange (7): PUBREL(7), and the publisher sends nothing more;
    // its PUBCOMP must come unprompted, as the first packet within 2 s.
    publisher.send(&packet(0x62, &7u16.to_be_bytes()));
    let comp7 = publisher.read_within(Duration::from_secs(2));
    let pub_after = store_until(&broker, b"exp-q2-pub", |v| v.inbound.is_empty());
    assert!(
        matches!(&comp7, Some(Read1::Packet(0x70, body)) if body.len() >= 2 && body[..2] == [0, 7] && (body.len() == 2 || body[2] == 0))
            && pub_after.inbound.is_empty(),
        "conformance-assert: pubcomp-after-expiry (comp7 {comp7:02x?}, inbound left {:?})",
        pub_after.inbound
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
