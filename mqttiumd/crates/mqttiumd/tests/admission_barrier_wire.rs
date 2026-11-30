//! Acknowledgement after ownership, read on the wire (Lot 13, the bar's
//! facility (a)): the broker's test hook holds the store command that
//! admits a publication at `admission.prepared` (every row written, COMMIT
//! not called), so a test sees what leaves while the broker does not yet
//! own the message, then releases it.
//!
//! A real executable over loopback TCP, built with the feature
//! `test-hooks` (`--test-control DIR --test-pause admission.prepared`),
//! with a minimal client written here whose decoder is independent of the
//! product codec. Native witnesses of the conformance gate: a message
//! `conformance-guard: <name>` names what must hold before a claim is
//! graded, `conformance-assert: <name>` the claim's own observation.
#![cfg(all(target_os = "linux", feature = "test-hooks"))]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;
const POINT: &str = "admission.prepared";

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// A broker whose every admission waits at `admission.prepared` until
    /// the test releases it.
    fn start_paused() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-admission-barrier-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(extra.split_whitespace());
        }
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "--test-control",
            dir.to_str().unwrap(),
            "--test-pause",
            POINT,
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

    /// Whether an admission has reached the barrier within 5 s.
    fn held(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        let wanted = format!("\"point\":\"{POINT}\"");
        while Instant::now() < deadline {
            let events = std::fs::read_to_string(self.dir.join("events.jsonl")).unwrap_or_default();
            if events
                .lines()
                .any(|line| line.contains("barrier_hit") && line.contains(&wanted))
            {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    fn release(&self) {
        std::fs::write(self.dir.join(format!("release-{POINT}")), b"go").expect("release");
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

/// What a read of one packet gives.
#[derive(Debug, PartialEq, Eq)]
enum Read1 {
    Packet(u8, Vec<u8>),
    /// EOF or a reset.
    Closed,
    /// Nothing within the read's limit.
    Silent,
}

struct Client {
    stream: TcpStream,
}

impl Client {
    fn connected(broker: &Broker, level: u8, client_id: &[u8]) -> Self {
        let stream = TcpStream::connect(broker.addr).expect("connect");
        let mut client = Self { stream };
        let mut body = Vec::new();
        bytes_field(b"MQTT", &mut body);
        body.push(level);
        body.push(0x02);
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        bytes_field(client_id, &mut body);
        client.send(&packet(0x10, &body));
        let read = client.read(Duration::from_secs(5));
        assert!(
            matches!(&read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0),
            "conformance-guard: connected ({read:02x?})"
        );
        client
    }

    fn send(&mut self, bytes: &[u8]) {
        let _ = self.stream.write_all(bytes);
    }

    /// One packet, or what ends the wait for it within `limit`.
    fn read(&mut self, limit: Duration) -> Read1 {
        self.stream.set_read_timeout(Some(limit)).unwrap();
        let mut first = [0u8; 1];
        match self.stream.read(&mut first) {
            Ok(0) => return Read1::Closed,
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return Read1::Silent;
            }
            Err(_) => return Read1::Closed,
        }
        // The rest of a packet that has begun is read with a longer limit.
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let mut byte = [0u8; 1];
            if self.stream.read_exact(&mut byte).is_err() {
                return Read1::Closed;
            }
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; length];
        if self.stream.read_exact(&mut body).is_err() {
            return Read1::Closed;
        }
        Read1::Packet(first[0], body)
    }

    fn subscribe(&mut self, level: u8, filter: &[u8], qos: u8) {
        let mut body = 1u16.to_be_bytes().to_vec();
        if level == V5 {
            body.push(0);
        }
        bytes_field(filter, &mut body);
        body.push(qos);
        self.send(&packet(0x82, &body));
        let read = self.read(Duration::from_secs(5));
        assert!(
            matches!(&read, Read1::Packet(0x90, body) if body.last() == Some(&qos)),
            "conformance-guard: subscribed ({read:02x?})"
        );
    }
}

/// A PUBLISH of `topic` at `qos` (1 or 2) with identifier `packet_id`.
fn publish(level: u8, qos: u8, topic: &[u8], packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(payload);
    packet(0x30 | (qos << 1), &body)
}

/// What the publisher reads while its admission is held at the barrier,
/// then after it is released, for one PUBLISH at `qos` (identifier 7); a
/// subscriber at `qos` on the same topic reads the message after the
/// release (the broker then owns it).
fn acknowledgement_around_ownership(level: u8, qos: u8) -> (Read1, Read1, Read1) {
    let broker = Broker::start_paused();
    let mut subscriber = Client::connected(&broker, level, b"owner-subscriber");
    subscriber.subscribe(level, b"own/t", qos);
    let mut publisher = Client::connected(&broker, level, b"owner-publisher");
    publisher.send(&publish(level, qos, b"own/t", 7, b"owned"));
    assert!(
        broker.held(),
        "conformance-guard: admission-held (the admission never reached {POINT})"
    );
    // The store holds every row of the admission, uncommitted: the broker
    // does not own the message yet, and nothing may acknowledge it.
    let while_held = publisher.read(Duration::from_millis(700));
    broker.release();
    let after = publisher.read(Duration::from_secs(5));
    let delivered = subscriber.read(Duration::from_secs(5));
    (while_held, after, delivered)
}

/// A PUBLISH at `qos` delivered to the subscriber with payload `owned`.
fn delivered(read: &Read1, qos: u8) -> bool {
    matches!(read, Read1::Packet(first, body) if first >> 4 == 3 && (first >> 1) & 3 == qos && body.ends_with(b"owned"))
}

/// An acknowledgement of type `kind` for identifier 7 that accepts the
/// message: reason absent, 0x00 or (PUBACK only) 0x10.
fn accepting(read: &Read1, kind: u8) -> bool {
    matches!(read, Read1::Packet(first, body)
        if *first == kind
            && body.len() >= 2
            && body[..2] == 7u16.to_be_bytes()
            && body.get(2).is_none_or(|&reason| reason == 0 || (kind == 0x40 && reason == 0x10)))
}

#[test]
fn a_puback_leaves_only_once_the_broker_owns_the_message() {
    let (while_held, after, delivery) = acknowledgement_around_ownership(V5, 1);
    assert!(
        while_held == Read1::Silent && accepting(&after, 0x40),
        "conformance-assert: puback-identifier (while the admission is held: {while_held:02x?}; after its release: {after:02x?})"
    );
    assert!(
        delivered(&delivery, 1),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
}

#[test]
fn a_pubrec_leaves_only_once_the_broker_owns_the_message() {
    let (while_held, after, delivery) = acknowledgement_around_ownership(V5, 2);
    assert!(
        while_held == Read1::Silent && accepting(&after, 0x50),
        "conformance-assert: pubrec-identifier (while the admission is held: {while_held:02x?}; after its release: {after:02x?})"
    );
    assert!(
        delivered(&delivery, 2),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
}

#[test]
fn a_legacy_pubrec_leaves_only_once_the_broker_owns_the_message() {
    let (while_held, after, delivery) = acknowledgement_around_ownership(V311, 2);
    assert!(
        while_held == Read1::Silent && after == Read1::Packet(0x50, 7u16.to_be_bytes().to_vec()),
        "conformance-assert: legacy-pubrec-identifier (while the admission is held: {while_held:02x?}; after its release: {after:02x?})"
    );
    assert!(
        delivered(&delivery, 2),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
}
