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
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;
/// Every row of the admission written, COMMIT not called.
const PREPARED: &str = "admission.prepared";
/// COMMIT returned, the store's answer not yet given to the broker.
const COMMITTED: &str = "admission.committed";

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// A broker whose every admission waits at `admission.prepared` until
    /// the test releases it.
    fn start_paused() -> Self {
        Self::start_with(&["--test-pause", "admission.prepared,admission.committed"])
    }

    /// A broker with no admission pause hooks.
    fn start_plain() -> Self {
        Self::start_with(&[])
    }

    fn start_with(extra: &[&str]) -> Self {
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

    /// The operation of the `nth` (from 1) admission held at `point`,
    /// once it is there (within 5 s).
    fn held(&self, point: &str, nth: usize) -> Option<String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let wanted = format!("\"point\":\"{point}\"");
        while Instant::now() < deadline {
            // Complete records only: the operation of one still being
            // written would be cut short.
            let events = journal::journal_file_text(self.dir.join("events.jsonl"));
            let hit = events
                .lines()
                .filter(|line| line.contains("barrier_hit") && line.contains(&wanted))
                .nth(nth - 1);
            if let Some(line) = hit {
                let operation = line
                    .split("\"operation\":")
                    .nth(1)
                    .and_then(|rest| rest.split([',', '}']).next())
                    .unwrap_or("")
                    .to_owned();
                return Some(operation);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        None
    }

    fn release(&self, point: &str) {
        std::fs::write(self.dir.join(format!("release-{point}")), b"go").expect("release");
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

/// What the publisher reads while its admission is held before COMMIT,
/// then while it is held after COMMIT (the store owns the message, the
/// broker has not been told), then once released.
struct AroundOwnership {
    before_commit: Read1,
    after_commit: Read1,
    released: Read1,
}

/// Holds one admission (the `nth` of the broker) at both barriers while
/// the publisher reads; the same operation must reach both.
fn hold_through_commit(broker: &Broker, publisher: &mut Client, nth: usize) -> AroundOwnership {
    let prepared = broker.held(PREPARED, nth);
    assert!(
        prepared.is_some(),
        "conformance-guard: admission-held (the admission never reached {PREPARED})"
    );
    let before_commit = publisher.read(Duration::from_millis(500));
    broker.release(PREPARED);
    let committed = broker.held(COMMITTED, nth);
    assert!(
        committed.is_some() && committed == prepared,
        "conformance-guard: admission-committed (prepared {prepared:?}, committed {committed:?})"
    );
    let after_commit = publisher.read(Duration::from_millis(300));
    broker.release(COMMITTED);
    let released = publisher.read(Duration::from_secs(5));
    AroundOwnership {
        before_commit,
        after_commit,
        released,
    }
}

/// One PUBLISH at `qos` (identifier 7) held through its commit; a
/// subscriber at `qos` on the same topic reads the message after the
/// release (the broker then owns it).
fn acknowledgement_around_ownership(level: u8, qos: u8) -> (AroundOwnership, Read1) {
    let broker = Broker::start_paused();
    let mut subscriber = Client::connected(&broker, level, b"owner-subscriber");
    subscriber.subscribe(level, b"own/t", qos);
    let mut publisher = Client::connected(&broker, level, b"owner-publisher");
    publisher.send(&publish(level, qos, b"own/t", 7, b"owned"));
    let around = hold_through_commit(&broker, &mut publisher, 1);
    let delivered = subscriber.read(Duration::from_secs(5));
    (around, delivered)
}

/// Nothing acknowledged before COMMIT, nor between COMMIT and the store's
/// answer to the broker, and the acknowledgement once released.
fn after_ownership(around: &AroundOwnership, kind: u8) -> bool {
    around.before_commit == Read1::Silent
        && around.after_commit == Read1::Silent
        && accepting(&around.released, kind)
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
    let (around, delivery) = acknowledgement_around_ownership(V5, 1);
    assert!(
        after_ownership(&around, 0x40),
        "conformance-assert: puback-identifier (before COMMIT: {:02x?}; after COMMIT, before the store's answer: {:02x?}; released: {:02x?})",
        around.before_commit,
        around.after_commit,
        around.released
    );
    assert!(
        delivered(&delivery, 1),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
}

#[test]
fn a_pubrec_leaves_only_once_the_broker_owns_the_message() {
    let (around, delivery) = acknowledgement_around_ownership(V5, 2);
    assert!(
        after_ownership(&around, 0x50),
        "conformance-assert: pubrec-identifier (before COMMIT: {:02x?}; after COMMIT, before the store's answer: {:02x?}; released: {:02x?})",
        around.before_commit,
        around.after_commit,
        around.released
    );
    assert!(
        delivered(&delivery, 2),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
}

/// The identifier of a QoS 1 or 2 PUBLISH read at level 4.
fn legacy_packet_id(read: &Read1) -> Option<[u8; 2]> {
    match read {
        Read1::Packet(first, body) if first >> 4 == 3 && body.len() >= 2 => {
            let at = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
            body.get(at..at + 2).map(|id| [id[0], id[1]])
        }
        _ => None,
    }
}

/// The subscriber's side of a QoS 2 delivery: PUBREC, the broker's
/// PUBREL, PUBCOMP.
fn complete_qos2(subscriber: &mut Client, delivery: &Read1) {
    let id = legacy_packet_id(delivery).expect("conformance-guard: subscriber-delivery");
    subscriber.send(&packet(0x50, &id));
    let pubrel = subscriber.read(Duration::from_secs(5));
    assert!(
        pubrel == Read1::Packet(0x62, id.to_vec()),
        "conformance-guard: subscriber-pubrel ({pubrel:02x?})"
    );
    subscriber.send(&packet(0x70, &id));
}

#[test]
fn a_legacy_pubrec_leaves_only_once_the_broker_owns_the_message() {
    let broker = Broker::start_paused();
    let mut subscriber = Client::connected(&broker, V311, b"owner-subscriber");
    subscriber.subscribe(V311, b"own/t", 2);
    let mut publisher = Client::connected(&broker, V311, b"owner-publisher");
    publisher.send(&publish(V311, 2, b"own/t", 7, b"owned"));
    let first = hold_through_commit(&broker, &mut publisher, 1);
    let pubrec = Read1::Packet(0x50, 7u16.to_be_bytes().to_vec());
    let delivery = subscriber.read(Duration::from_secs(5));
    assert!(
        delivered(&delivery, 2),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
    complete_qos2(&mut subscriber, &delivery);
    // The PUBLISH again (DUP 1) before PUBREL: the same exchange, answered
    // by PUBREC again and delivered onward once only.
    let mut duplicate = publish(V311, 2, b"own/t", 7, b"owned");
    duplicate[0] |= 0x08;
    publisher.send(&duplicate);
    let again = publisher.read(Duration::from_secs(5));
    let redelivered = subscriber.read(Duration::from_millis(500));
    // PUBREL ends the exchange with PUBCOMP of the same identifier.
    publisher.send(&packet(0x62, &7u16.to_be_bytes()));
    let pubcomp = publisher.read(Duration::from_secs(5));
    // Identifier 7 reused for a new message: a new exchange, owned before
    // its PUBREC as well, and delivered.
    publisher.send(&publish(V311, 2, b"own/t", 7, b"owned again"));
    let reused = hold_through_commit(&broker, &mut publisher, 2);
    let new_delivery = subscriber.read(Duration::from_secs(5));
    let owned = |around: &AroundOwnership| {
        around.before_commit == Read1::Silent
            && around.after_commit == Read1::Silent
            && around.released == pubrec
    };
    assert!(
        owned(&first)
            && again == pubrec
            && redelivered == Read1::Silent
            && pubcomp == Read1::Packet(0x70, 7u16.to_be_bytes().to_vec())
            && owned(&reused)
            && matches!(&new_delivery, Read1::Packet(f, body) if f >> 4 == 3 && body.ends_with(b"owned again")),
        "conformance-assert: legacy-pubrec-identifier (first: {:02x?} / {:02x?} / {:02x?}; duplicate: {again:02x?}, redelivered {redelivered:02x?}; PUBREL: {pubcomp:02x?}; reused: {:02x?} / {:02x?} / {:02x?}, delivered {new_delivery:02x?})",
        first.before_commit,
        first.after_commit,
        first.released,
        reused.before_commit,
        reused.after_commit,
        reused.released
    );
}

fn legacy_publish_payload(read: &Read1) -> Option<(Vec<u8>, Vec<u8>)> {
    let Read1::Packet(first, body) = read else {
        return None;
    };
    if first >> 4 != 3 || body.len() < 2 {
        return None;
    }
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let mut at = 2 + len;
    if first & 0x06 != 0 {
        at += 2;
    }
    if at > body.len() {
        return None;
    }
    Some((body[2..2 + len].to_vec(), body[at..].to_vec()))
}

#[test]
fn a_legacy_qos1_identifier_reused_after_its_puback_is_a_new_message() {
    // 1. Stalled admission: PUBACK must not be sent before the broker commits
    // ownership of the MQTT 3.1.1 QoS 1 publication.
    let (around, delivery) = acknowledgement_around_ownership(V311, 1);
    assert!(
        after_ownership(&around, 0x40),
        "conformance-assert: legacy-qos1-reuse-is-new (premature PUBACK before ownership: before_commit {:02x?}, after_commit {:02x?}, released {:02x?})",
        around.before_commit,
        around.after_commit,
        around.released
    );
    assert!(
        delivered(&delivery, 1),
        "conformance-guard: owned-message-delivered ({delivery:02x?})"
    );
    // 2. Reused Packet Identifier after PUBACK with both DUP 0 and DUP 1:
    // treated as a new publication both times.
    for dup in [false, true] {
        let broker = Broker::start_plain();
        let mut subscriber = Client::connected(&broker, V311, b"reuse-sub");
        subscriber.subscribe(V311, b"ri/t", 0);
        subscriber.subscribe(V311, b"ri/m", 0);
        let mut publisher = Client::connected(&broker, V311, b"reuse-pub");
        publisher.send(&publish(V311, 1, b"ri/t", 5, b"one"));
        assert_eq!(
            publisher.read(Duration::from_secs(5)),
            Read1::Packet(0x40, vec![0, 5]),
            "conformance-guard: first-puback"
        );
        let mut reused = publish(V311, 1, b"ri/t", 5, b"two");
        if dup {
            reused[0] |= 0x08;
        }
        publisher.send(&reused);
        let answer = publisher.read(Duration::from_secs(1));
        let mut payloads = Vec::new();
        for _ in 0..40 {
            let mut mbody = Vec::new();
            bytes_field(b"ri/m", &mut mbody);
            mbody.extend_from_slice(b"marker");
            publisher.send(&packet(0x30, &mbody));
            publisher.send(&[0xc0, 0]);
            assert_eq!(
                publisher.read(Duration::from_secs(5)),
                Read1::Packet(0xd0, vec![]),
                "conformance-guard: marker-pingresp"
            );
            loop {
                let got = subscriber.read(Duration::from_secs(5));
                let (topic, payload) = legacy_publish_payload(&got).unwrap_or_else(|| {
                    panic!("conformance-guard: subscriber-publish ({got:02x?})")
                });
                if topic == b"ri/m" {
                    break;
                }
                payloads.push(payload);
            }
            if payloads.len() >= 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(
            answer == Read1::Packet(0x40, vec![0, 5])
                && payloads == [b"one".to_vec(), b"two".to_vec()],
            "conformance-assert: legacy-qos1-reuse-is-new (DUP {dup}: answer {answer:02x?}, payloads {payloads:?})"
        );
    }
}
