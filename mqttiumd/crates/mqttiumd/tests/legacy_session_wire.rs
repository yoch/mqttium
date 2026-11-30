//! MQTT 3.1.1 CleanSession read on the wire (design 8 of lot 13): two
//! unrelated persistent clients A and B on one store, a broker restart,
//! then A connecting with CleanSession 1 and again with CleanSession 0,
//! and B resuming. Each CONNACK's flags byte, each session's own
//! subscription and unacknowledged delivery, and, once the broker is
//! stopped, the SQLite rows of each session.
//!
//! A real executable over loopback TCP with a minimal client written here
//! (as in `resume_phases_wire.rs`), whose decoder is independent of the
//! product codec. Native witnesses of the conformance gate: a message
//! `conformance-guard: <name>` names what must hold before a claim is
//! graded, `conformance-assert: <name>` the claim's own observation. Every
//! "nothing else" is read up to a positive marker, a fresh publication.
//! Where one exchange decides several claims, the state is asserted before
//! the Session Present flag, so that a mutant of one is graded at its own
//! assertion.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
}

impl Broker {
    fn start(dir: &Path) -> Self {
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
        Self {
            child: Some(child),
            addr,
        }
    }

    /// A clean stop (SIGINT), which must succeed.
    fn stop(mut self) {
        let mut child = self.child.take().expect("a running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "the broker stopped cleanly: {status}");
                return;
            }
            assert!(Instant::now() < deadline, "the broker stops within 5 s");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-legacy-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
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

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

/// A PUBLISH as the client reads it.
#[derive(Debug)]
struct Publish {
    topic: String,
    packet_id: Option<u16>,
    payload: Vec<u8>,
}

struct Client {
    stream: TcpStream,
    level: u8,
}

impl Client {
    /// CONNECT, at `level`; a persistent session (Clean Start / Clean
    /// Session 0, and at level 5 a Session Expiry Interval of 300 s) unless
    /// `clean`. Returns the client and the CONNACK flags byte.
    fn connect(addr: SocketAddr, level: u8, id: &str, clean: bool) -> (Self, u8) {
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(level);
        body.push(if clean { 0x02 } else { 0x00 });
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            if clean {
                body.push(0);
            } else {
                body.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
            }
        }
        text(id, &mut body);
        stream.write_all(&packet(0x10, &body)).unwrap();
        let mut client = Self { stream, level };
        let (first, connack) = client.read();
        assert_eq!(first, 0x20, "a CONNACK");
        assert_eq!(connack[1], 0, "a successful CONNACK");
        (client, connack[0])
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut first = [0u8; 1];
        self.stream
            .read_exact(&mut first)
            .expect("read packet type");
        let mut length = Vec::new();
        loop {
            let mut byte = [0u8; 1];
            self.stream
                .read_exact(&mut byte)
                .expect("read remaining length");
            length.push(byte[0]);
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; read_varint(&length).0];
        self.stream.read_exact(&mut body).expect("read body");
        (first[0], body)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn ack(&mut self, first: u8, packet_id: u16) {
        self.send(&packet(first, &packet_id.to_be_bytes()));
    }

    fn subscribe(&mut self, packet_id: u16, filter: &str, qos: u8) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        text(filter, &mut body);
        body.push(qos);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert_eq!(first, 0x90, "a SUBACK");
        assert_eq!(&suback[..2], &packet_id.to_be_bytes());
        assert_eq!(suback.last(), Some(&qos), "the QoS granted");
    }

    /// Publishes and completes the publisher's side of the exchange.
    fn publish(&mut self, packet_id: u16, topic: &str, payload: &[u8], qos: u8) {
        let mut body = Vec::new();
        text(topic, &mut body);
        if qos > 0 {
            body.extend_from_slice(&packet_id.to_be_bytes());
        }
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(payload);
        self.send(&packet(0x30 | (qos << 1), &body));
        match qos {
            1 => {
                let (first, puback) = self.read();
                assert_eq!(first, 0x40, "the publisher's PUBACK");
                assert_eq!(&puback[..2], &packet_id.to_be_bytes());
                assert!(puback.len() == 2 || puback[2] < 0x80, "an accepted PUBLISH");
            }
            2 => {
                let (first, pubrec) = self.read();
                assert_eq!(first, 0x50, "the publisher's PUBREC");
                assert_eq!(&pubrec[..2], &packet_id.to_be_bytes());
                assert!(pubrec.len() == 2 || pubrec[2] < 0x80, "an accepted PUBLISH");
                self.ack(0x62, packet_id);
                let (first, _) = self.read();
                assert_eq!(first, 0x70, "the publisher's PUBCOMP");
            }
            _ => self.ping(),
        }
    }

    fn ping(&mut self) {
        self.send(&[0xc0, 0]);
        let (first, _) = self.read();
        assert_eq!(first, 0xd0, "a PINGRESP");
    }

    fn decode_publish(&self, first: u8, body: &[u8]) -> Publish {
        let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = String::from_utf8(body[2..2 + length].to_vec()).expect("a UTF-8 topic");
        let mut at = 2 + length;
        let packet_id = (first & 0x06 != 0).then(|| {
            at += 2;
            u16::from_be_bytes([body[at - 2], body[at - 1]])
        });
        if self.level == V5 {
            let (properties, used) = read_varint(&body[at..]);
            at += used + properties;
        }
        Publish {
            topic,
            packet_id,
            payload: body[at..].to_vec(),
        }
    }

    fn disconnect(mut self) {
        self.send(&[0xe0, 0]);
    }
}

/// The durable outbound claims and obligations of the session of
/// `client_id`, read from the stopped broker's store.
fn durable_work(dir: &Path, client_id: &str) -> (usize, usize) {
    let state = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite"))
        .expect("inspect the store");
    let session = state
        .sessions
        .iter()
        .find(|(_, record)| record.client_id == client_id.as_bytes())
        .map(|(id, _)| *id)
        .expect("the session is stored");
    (
        state
            .outbound
            .values()
            .filter(|r| r.target == session)
            .count(),
        state
            .obligations
            .values()
            .filter(|r| r.target == session)
            .count(),
    )
}

/// What `client` reads up to a fence: it subscribes to `fence` (QoS 1;
/// the packets read before the SUBACK are kept), the publisher sends each
/// of `sent` at QoS 1, then a fence message on `fence`. Every fresh QoS 1
/// PUBLISH read is acknowledged; a DUP one is left unacknowledged. Returns
/// the packets read before the fence message, SUBACK excluded.
fn observe(
    client: &mut Client,
    publisher: &mut Client,
    fence: &str,
    sent: &[(&str, &[u8])],
) -> Vec<(u8, Vec<u8>)> {
    let mut before = Vec::new();
    let mut body = 9u16.to_be_bytes().to_vec();
    text(fence, &mut body);
    body.push(1);
    client.send(&packet(0x82, &body));
    loop {
        let (first, body) = client.read();
        if first == 0x90 && body[..2] == [0, 9] {
            break;
        }
        before.push((first, body));
        assert!(
            before.len() <= 8,
            "conformance-guard: fence-subscribed ({before:02x?})"
        );
    }
    for (index, (topic, payload)) in sent.iter().enumerate() {
        publisher.publish(50 + index as u16, topic, payload, 1);
    }
    publisher.publish(60, fence, b"fence", 1);
    loop {
        let (first, body) = client.read();
        if first == 0x32 {
            let read = client.decode_publish(first, &body);
            client.ack(0x40, read.packet_id.expect("a QoS 1 PUBLISH"));
            if read.topic == fence {
                return before;
            }
        }
        before.push((first, body));
        assert!(
            before.len() <= 8,
            "conformance-guard: fence-reached ({before:02x?})"
        );
    }
}

/// A persistent client subscribed to `topic`, holding the first send of
/// `payload` on it unacknowledged, opened as an unknown ClientId (A first,
/// then B while A's session is stored). Returns that PUBLISH's identifier.
fn holding(broker: &Broker, publisher: &mut Client, id: &str, topic: &str, payload: &[u8]) -> u16 {
    let (mut client, flags) = Client::connect(broker.addr, V311, id, false);
    if id == "legacy-a" {
        assert_eq!(
            flags, 0,
            "conformance-assert: unknown-session-present-0 (a first CleanSession 0 open of {id})"
        );
    } else {
        // Another ClientId while A's session is stored: a session of its own.
        assert_eq!(
            flags, 0,
            "conformance-assert: distinct-client-new-session (a first CleanSession 0 open of {id})"
        );
    }
    client.subscribe(1, topic, 1);
    publisher.publish(30, topic, payload, 1);
    let (first, body) = client.read();
    let read = client.decode_publish(first, &body);
    assert!(
        first == 0x32 && read.topic == topic && read.payload == payload,
        "conformance-guard: first-send ({first:#04x} {read:?})"
    );
    drop(client);
    read.packet_id.expect("conformance-guard: first-send")
}

/// A QoS 1 PUBLISH with this fixed-header byte, topic and payload, and
/// this identifier when one is given.
fn is_publish(
    packet: &(u8, Vec<u8>),
    first: u8,
    topic: &str,
    packet_id: Option<u16>,
    payload: &[u8],
) -> bool {
    let (byte, body) = packet;
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    *byte == first
        && &body[2..2 + length] == topic.as_bytes()
        && packet_id.is_none_or(|id| body[2 + length..4 + length] == id.to_be_bytes())
        && &body[4 + length..] == payload
}

/// What a client of the session of `topic` reads before the fence: exactly
/// the DUP of its held delivery, then the fresh message on its own topic.
fn own_state(
    before: &[(u8, Vec<u8>)],
    topic: &str,
    held: u16,
    payload: &[u8],
    fresh: &[u8],
) -> bool {
    before.len() == 2
        && is_publish(&before[0], 0x3a, topic, Some(held), payload)
        && is_publish(&before[1], 0x32, topic, None, fresh)
}

#[test]
fn legacy_clean_session_replaces_only_the_named_durable_session() {
    let dir = temp_dir("clean-session");
    let broker = Broker::start(&dir);
    // The publisher is an MQTT 5 client, outside every 3.1.1 rule here.
    let (mut publisher, _) = Client::connect(broker.addr, V5, "legacy-pub", true);
    // Two unknown clients open persistent sessions; each holds its own
    // unacknowledged QoS 1 delivery when its socket drops.
    let a_id = holding(&broker, &mut publisher, "legacy-a", "a/t", b"A1");
    let b_id = holding(&broker, &mut publisher, "legacy-b", "b/t", b"B1");
    publisher.disconnect();
    broker.stop();

    // A clean restart on the same store: each resumes exactly its own
    // state, its subscription and its held delivery (original identifier,
    // DUP, payload).
    let broker = Broker::start(&dir);
    let (mut publisher, _) = Client::connect(broker.addr, V5, "legacy-pub", true);
    let (mut a, a_flags) = Client::connect(broker.addr, V311, "legacy-a", false);
    let before = observe(&mut a, &mut publisher, "a/f1", &[("a/t", b"A-fresh")]);
    assert!(
        own_state(&before, "a/t", a_id, b"A1", b"A-fresh"),
        "conformance-assert: session-state-kept (A after the restart: {before:02x?})"
    );
    assert_eq!(
        a_flags, 1,
        "conformance-assert: stored-session-present-1 (A resumes a stored session)"
    );
    let (mut b, b_flags) = Client::connect(broker.addr, V311, "legacy-b", false);
    let before = observe(&mut b, &mut publisher, "b/f1", &[("b/t", b"B-fresh")]);
    assert!(
        b_flags == 1 && own_state(&before, "b/t", b_id, b"B1", b"B-fresh"),
        "B after the restart: {b_flags} {before:02x?}"
    );
    drop(a);
    drop(b);

    // A with CleanSession 1: the old session is discarded (no replay of A1,
    // no route a/t), and the CONNACK says no session is present.
    let (mut a, a_flags) = Client::connect(broker.addr, V311, "legacy-a", true);
    let before = observe(&mut a, &mut publisher, "a/f2", &[("a/t", b"A2")]);
    assert!(
        before.is_empty(),
        "conformance-assert: previous-session-discarded (A with CleanSession 1 read {before:02x?})"
    );
    assert_eq!(
        a_flags, 0,
        "conformance-assert: clean-session-present-0 (A with CleanSession 1)"
    );
    // Work of the clean session: a route and an unacknowledged delivery.
    a.subscribe(3, "a/tmp", 1);
    publisher.publish(43, "a/tmp", b"T1", 1);
    let (first, body) = a.read();
    let read = a.decode_publish(first, &body);
    assert!(
        first == 0x32 && read.topic == "a/tmp",
        "the clean session's delivery"
    );
    drop(a);

    // A with CleanSession 0 again: nothing of the clean session is reused
    // (no T1, no route a/tmp), and no session is present.
    let (mut a, a_flags) = Client::connect(broker.addr, V311, "legacy-a", false);
    let before = observe(&mut a, &mut publisher, "a/f3", &[("a/tmp", b"T2")]);
    assert!(
        before.is_empty(),
        "conformance-assert: clean-state-not-reused (A after its clean session read {before:02x?})"
    );
    assert_eq!(a_flags, 0, "the clean session ended with its connection");
    a.disconnect();

    // B, untouched by A's clean session: its stored session, its original
    // claim and payload, and its old filter still routing.
    let (mut b, b_flags) = Client::connect(broker.addr, V311, "legacy-b", false);
    let before = observe(&mut b, &mut publisher, "b/f2", &[("b/t", b"B2")]);
    assert!(
        b_flags == 1 && own_state(&before, "b/t", b_id, b"B1", b"B2"),
        "B untouched (B after A's clean session: {b_flags} {before:02x?})"
    );
    b.ack(0x40, b_id);
    b.ping();
    b.disconnect();
    publisher.disconnect();
    broker.stop();
    // By session: neither A's nor B's session holds a claim or obligation.
    assert_eq!(
        durable_work(&dir, "legacy-a"),
        (0, 0),
        "A holds nothing durable"
    );
    assert_eq!(
        durable_work(&dir, "legacy-b"),
        (0, 0),
        "B holds nothing durable"
    );
    let _ = std::fs::remove_dir_all(&dir);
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
