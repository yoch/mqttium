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
        let mut client = Self::resuming(broker, level, client_id);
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

const RETURNS: [u8; 2] = [V5, V311];

/// A publisher that comes back on a second connection while its message
/// waits in the store.
struct ComesBack {
    broker: Broker,
    level: u8,
    /// Subscribed to `back/t` at QoS 1.
    reader: Client,
    other: Client,
    /// The second connection of the publisher.
    back: Client,
    /// The admissions let through.
    admitted: usize,
}

impl ComesBack {
    /// The publisher sends "first" with identifier 7 at `qos`, then resumes
    /// its session on another connection. That connection is answered first,
    /// then the message is stored and `reader` has it. `back` has read its
    /// CONNACK only.
    fn before_its_copy(run: u8, qos: u8) -> Self {
        let mut comes = Self::while_its_message_is_stored(run, qos);
        comes.stored();
        comes
    }

    /// The same, before the message is stored: its admission is the next one
    /// to let through (`stored`).
    fn while_its_message_is_stored(level: u8, qos: u8) -> Self {
        // Messages that keep the store busy: a session comes back between two
        // of them, before the message of the publisher that waits behind.
        const AHEAD: u16 = 4;
        let broker = Broker::start_with(&["--test-pause", "admission.prepared"]);
        let mut reader = Client::connected(&broker, level, b"back-reader");
        reader.subscribe(level, b"back/t", 1);
        let mut other = Client::connected(&broker, level, b"back-other");
        let mut before = Client::resuming(&broker, level, b"back");
        assert!(
            before.resumed(Duration::from_secs(5)).is_some(),
            "conformance-guard: publisher-connected"
        );
        for packet_id in 1..=AHEAD {
            other.send(&retained(publish(
                level,
                1,
                b"back/other",
                packet_id,
                b"ahead",
            )));
        }
        // Its PINGRESP says that the broker has what it sent.
        other.until_pong();
        before.send(&publish(level, qos, b"back/t", 7, b"first"));
        assert_eq!(before.until_pong(), [], "conformance-guard: message-waits");
        let back = Client::resuming(&broker, level, b"back");
        let mut comes = Self {
            broker,
            level,
            reader,
            other,
            back,
            admitted: 0,
        };
        let mut present = None;
        for left in (0..AHEAD).rev() {
            comes.admits();
            let patience = Duration::from_millis(if left == 0 { 3_000 } else { 300 });
            present = present.or_else(|| comes.back.resumed(patience));
        }
        assert_eq!(
            present,
            Some(true),
            "conformance-guard: resumed-before-the-message-is-stored"
        );
        comes
    }

    /// The first message of the publisher is stored, and `reader` has it.
    #[track_caller]
    fn stored(&mut self) {
        self.admits();
        assert_eq!(
            self.read(1),
            [b"first"],
            "conformance-guard: message-stored"
        );
    }

    /// Lets the next admission through, once it is held.
    #[track_caller]
    fn admits(&mut self) {
        self.admitted += 1;
        assert!(
            self.broker.held(PREPARED, self.admitted).is_some(),
            "conformance-guard: admission-held ({})",
            self.admitted
        );
        self.broker.release(PREPARED);
    }

    /// The next `count` payloads of `reader`.
    #[track_caller]
    fn read(&mut self, count: usize) -> Vec<Vec<u8>> {
        (0..count)
            .map(|_| match self.reader.read(Duration::from_secs(5)) {
                Read1::Packet(first, body) if first >> 4 == 3 => {
                    // `back/t`, the identifier, then no property.
                    let at = 2 + 6 + 2 + usize::from(self.level == V5);
                    body[at..].to_vec()
                }
                read => panic!("conformance-guard: reader-publish ({read:02x?})"),
            })
            .collect()
    }

    /// What `reader` still has, up to a last message of another client.
    #[track_caller]
    fn rest(mut self) -> Vec<Vec<u8>> {
        self.other
            .send(&publish(self.level, 1, b"back/t", 9, b"last"));
        self.admits();
        let mut rest = Vec::new();
        while rest.last().is_none_or(|payload| payload != b"last") {
            rest.append(&mut self.read(1));
        }
        rest.pop();
        rest
    }
}

impl Client {
    /// A connection that resumes the session of `client_id`, its CONNACK not
    /// read. The session outlives it.
    fn resuming(broker: &Broker, level: u8, client_id: &[u8]) -> Self {
        let stream = TcpStream::connect(broker.addr).expect("connect");
        let mut client = Self { stream };
        let mut body = Vec::new();
        bytes_field(b"MQTT", &mut body);
        body.extend_from_slice(&[level, 0, 0, 60]);
        if level == V5 {
            // A Session Expiry Interval of 300 seconds.
            body.extend_from_slice(&[5, 0x11, 0, 0, 1, 0x2c]);
        }
        bytes_field(client_id, &mut body);
        client.send(&packet(0x10, &body));
        client
    }

    /// Whether the CONNACK says that the session was present; `None` if it does
    /// not come within `limit`.
    fn resumed(&mut self, limit: Duration) -> Option<bool> {
        match self.read(limit) {
            Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0 => Some(body[0] == 1),
            Read1::Silent => None,
            read => panic!("conformance-guard: connack ({read:02x?})"),
        }
    }

    /// What comes before the answer to a PINGREQ: the broker has read what was
    /// sent before it.
    fn until_pong(&mut self) -> Vec<Read1> {
        self.send(&[0xc0, 0]);
        let mut before = Vec::new();
        loop {
            match self.read(Duration::from_secs(5)) {
                Read1::Packet(0xd0, _) => return before,
                Read1::Packet(first, body) => before.push(Read1::Packet(first, body)),
                ended => panic!("conformance-guard: pingresp ({ended:02x?})"),
            }
        }
    }
}

/// A PUBLISH with RETAIN 1: it goes to the store, whoever receives it.
fn retained(mut publish: Vec<u8>) -> Vec<u8> {
    publish[0] |= 0x01;
    publish
}

/// The copy (DUP 1) of a PUBLISH.
fn copy_of(mut publish: Vec<u8>) -> Vec<u8> {
    publish[0] |= 0x08;
    publish
}

/// The PUBACK of a message goes to the connection that carried it. Sent to the
/// next connection of its publisher, before the copy, it frees the identifier
/// for a new message that the broker takes for one more copy: the new message
/// is acknowledged and lost.
#[test]
fn a_message_sent_after_a_copy_is_not_taken_for_it() {
    for run in RETURNS {
        let level = run;
        let mut comes = ComesBack::before_its_copy(run, 1);
        let first = publish(level, 1, b"back/t", 7, b"first");
        let second = publish(level, 1, b"back/t", 7, b"second");
        comes.back.send(&copy_of(first));
        // The copy is in the store: an answer now is not its own.
        let early = comes.back.until_pong();
        if early.iter().any(|read| accepting(read, 0x40)) {
            comes.back.send(&second);
            comes.back.until_pong();
            comes.admits();
        } else {
            comes.admits();
            let answer = comes.back.read(Duration::from_secs(5));
            assert!(
                accepting(&answer, 0x40),
                "level {level}: the copy is answered ({answer:02x?})"
            );
            comes.back.send(&second);
            comes.admits();
        }
        let answer = comes.back.read(Duration::from_secs(5));
        assert!(
            accepting(&answer, 0x40),
            "level {level}: the second message is acknowledged ({answer:02x?})"
        );
        // QoS 1: the copy may be delivered again.
        assert_eq!(
            comes.rest(),
            [b"first".to_vec(), b"second".to_vec()],
            "level {level}: what is acknowledged is delivered ({early:02x?} before the copy was stored)"
        );
    }
}

/// A client that lost its state while its message was being stored counts its
/// identifiers from the start again. Its next message has the identifier of the
/// first, and is stored and acknowledged for itself, whatever the QoS of both.
/// DUP makes no difference: it is set too when the next message was lost with a
/// connection before the broker had it.
#[test]
fn a_message_under_the_identifier_of_one_being_stored_is_stored_too() {
    for run in RETURNS {
        let level = run;
        for (first, second, dup) in [(1, 1, true), (1, 2, false), (2, 1, false), (2, 2, true)] {
            let case = format!("level {level}, QoS {first} then {second}, DUP {dup}");
            let mut comes = ComesBack::while_its_message_is_stored(run, first);
            let mut next = publish(level, second, b"back/t", 7, b"second");
            if dup {
                next = copy_of(next);
            }
            comes.back.send(&next);
            assert_eq!(comes.back.until_pong(), [], "{case}: nothing is stored yet");
            comes.admits();
            assert!(
                comes.broker.held(PREPARED, comes.admitted + 1).is_some(),
                "{case}: the second message goes to the store"
            );
            assert_eq!(
                comes.back.until_pong(),
                [],
                "{case}: no answer of the first"
            );
            comes.admits();
            let answer = comes.back.read(Duration::from_secs(5));
            let wanted = if second == 1 { 0x40 } else { 0x50 };
            assert!(accepting(&answer, wanted), "{case}: {answer:02x?}");
            // The reader has the first one now only: the store, which its
            // delivery needs too, was held at the second.
            assert_eq!(
                comes.read(2),
                [b"first".to_vec(), b"second".to_vec()],
                "{case}: both, in their order"
            );
            assert_eq!(comes.rest(), Vec::<Vec<u8>>::new(), "{case}: once each");
        }
    }
}

/// The same once the first message is stored at QoS 2 and waits for a PUBREL
/// that its client has forgotten. The first message stays delivered, once.
#[test]
fn a_message_under_the_identifier_of_one_that_waits_for_its_pubrel_is_stored_too() {
    for run in RETURNS {
        let level = run;
        for (second, dup) in [(1, false), (2, false), (2, true)] {
            let case = format!("level {level}, QoS 2 then {second}, DUP {dup}");
            let mut comes = ComesBack::before_its_copy(run, 2);
            let mut next = publish(level, second, b"back/t", 7, b"second");
            if dup {
                next = copy_of(next);
            }
            comes.back.send(&next);
            assert!(
                comes.broker.held(PREPARED, comes.admitted + 1).is_some(),
                "{case}: the second message goes to the store"
            );
            assert_eq!(
                comes.back.until_pong(),
                [],
                "{case}: no answer of the first"
            );
            comes.admits();
            let answer = comes.back.read(Duration::from_secs(5));
            let wanted = if second == 1 { 0x40 } else { 0x50 };
            assert!(accepting(&answer, wanted), "{case}: {answer:02x?}");
            if second == 2 {
                comes.back.send(&packet(0x62, &7u16.to_be_bytes()));
                let ended = comes.back.read(Duration::from_secs(5));
                assert!(accepting(&ended, 0x70), "{case}: {ended:02x?}");
            }
            assert_eq!(comes.rest(), [b"second".to_vec()], "{case}: once each");
        }
    }
}

/// The first message stays owed to a reader that is away when the second takes
/// its identifier: the reader has each once.
#[test]
fn a_message_whose_identifier_was_taken_is_still_owed_to_its_reader() {
    for run in RETURNS {
        let level = run;
        let broker = Broker::start_with(&[]);
        let session = |client_id: &[u8]| {
            let mut client = Client::resuming(&broker, level, client_id);
            assert!(client.resumed(Duration::from_secs(5)).is_some());
            client
        };
        session(b"away").subscribe(level, b"back/t", 1);
        for payload in [&b"first"[..], b"second"] {
            // Its PUBREL never comes: the client starts again.
            let mut publisher = session(b"back");
            publisher.send(&publish(level, 2, b"back/t", 7, payload));
            let answer = publisher.read(Duration::from_secs(5));
            assert!(accepting(&answer, 0x50), "level {level}: {answer:02x?}");
        }
        let mut reader = session(b"away");
        let mut read = Vec::new();
        for _ in 0..2 {
            let Read1::Packet(_, body) = reader.read(Duration::from_secs(5)) else {
                break;
            };
            // `back/t`, the identifier, then no property.
            read.push(body[2 + 6 + 2 + usize::from(level == V5)..].to_vec());
        }
        assert_eq!(read, [&b"first"[..], b"second"], "level {level}");
        assert_eq!(reader.until_pong(), [], "level {level}: once each");
    }
}

/// The same bytes again at QoS 2 are a copy, with DUP or without it, as some
/// clients send them: one PUBREC, and the message is delivered once.
#[test]
fn the_same_content_again_at_qos_2_is_a_copy_whatever_dup_says() {
    for run in RETURNS {
        let level = run;
        for dup in [false, true] {
            let mut comes = ComesBack::before_its_copy(run, 2);
            let mut again = publish(level, 2, b"back/t", 7, b"first");
            if dup {
                again = copy_of(again);
            }
            comes.back.send(&again);
            let answers = comes.back.until_pong();
            assert!(
                answers.len() == 1 && accepting(&answers[0], 0x50),
                "level {level}, DUP {dup}: {answers:02x?}"
            );
            assert_eq!(comes.rest(), [] as [Vec<u8>; 0], "level {level}, DUP {dup}");
        }
    }
}

/// The same for the PUBREC of a message at QoS 2: the copy gets the only one,
/// and a new message with the identifier has its own exchange.
#[test]
fn the_copy_of_a_stored_message_gets_the_only_pubrec() {
    for run in RETURNS {
        let level = run;
        let mut comes = ComesBack::before_its_copy(run, 2);
        let pubrel = packet(0x62, &7u16.to_be_bytes());
        let early = comes.back.until_pong();
        comes
            .back
            .send(&copy_of(publish(level, 2, b"back/t", 7, b"first")));
        let answers = comes.back.until_pong();
        assert!(
            early.is_empty() && answers.len() == 1 && accepting(&answers[0], 0x50),
            "level {level}: one PUBREC, after the copy ({early:02x?} before it, then {answers:02x?})"
        );
        comes.back.send(&pubrel);
        let ended = comes.back.read(Duration::from_secs(5));
        assert!(
            accepting(&ended, 0x70),
            "level {level}: the exchange ends ({ended:02x?})"
        );
        comes.back.send(&publish(level, 2, b"back/t", 7, b"second"));
        comes.admits();
        let answer = comes.back.read(Duration::from_secs(5));
        assert!(
            accepting(&answer, 0x50),
            "level {level}: the second message is received ({answer:02x?})"
        );
        assert_eq!(
            comes.rest(),
            [b"second".to_vec()],
            "level {level}: each message once"
        );
    }
}

/// A SUBSCRIBE waits for a slow store. The other client on the same broker is
/// sent its messages meanwhile, and none is lost of those published for the one
/// that waits, before its SUBSCRIBE or after it.
#[test]
fn a_suback_that_waits_costs_no_message_of_a_reader() {
    let broker = Broker::start_with(&["--test-pause", PREPARED]);
    let mut waits = Client::connected(&broker, V311, b"slow-waits");
    waits.subscribe(V311, b"slow/own", 0);
    let mut beside = Client::connected(&broker, V311, b"slow-beside");
    beside.subscribe(V311, b"slow/beside", 0);
    let mut first = Client::connected(&broker, V311, b"slow-first");
    let mut second = Client::connected(&broker, V311, b"slow-second");
    let mut elsewhere = Client::connected(&broker, V311, b"slow-elsewhere");
    first.send(&retained(publish(V311, 1, b"slow/stored", 1, b"held")));
    assert!(broker.held(PREPARED, 1).is_some(), "the store waits");

    let live = |topic: &[u8], n: u8| {
        let mut body = Vec::new();
        bytes_field(topic, &mut body);
        body.push(n);
        packet(0x30, &body)
    };
    let own: Vec<_> = (0..40u8).map(|n| vec![n]).collect();
    for n in 0..20 {
        second.send(&live(b"slow/own", n));
    }
    let mut body = vec![0, 2];
    for n in 0..9u8 {
        body.extend_from_slice(&[0, 6, b's', b'l', b'o', b'w', b'/', b'0' + n, 0]);
    }
    waits.send(&packet(0x82, &body));
    std::thread::sleep(Duration::from_millis(50));
    for n in 20..40 {
        second.send(&live(b"slow/own", n));
    }
    for n in 0..100 {
        elsewhere.send(&live(b"slow/beside", n));
        let read = legacy_publish_payload(&beside.read(Duration::from_secs(5)));
        assert_eq!(read, Some((b"slow/beside".to_vec(), vec![n])));
    }
    broker.release(PREPARED);
    let (mut acknowledged, mut read) = (false, Vec::new());
    while !acknowledged || read.len() < own.len() {
        match waits.read(Duration::from_secs(5)) {
            Read1::Packet(0x90, _) => acknowledged = true,
            other => {
                let message = legacy_publish_payload(&other);
                read.push(
                    message
                        .unwrap_or_else(|| panic!("{other:02x?} after {read:?}"))
                        .1,
                );
            }
        }
    }
    assert_eq!(read, own);
}

/// The store takes the message of another client and does not answer. Those that
/// two sessions exchange that end with their connections go on: nothing is asked
/// of the store for them.
#[test]
fn the_messages_of_clean_sessions_wait_for_no_store() {
    let broker = Broker::start_with(&["--test-pause", PREPARED]);
    let clean = |client_id: &[u8]| {
        let mut client = Client {
            stream: TcpStream::connect(broker.addr).expect("connect"),
        };
        let mut body = b"\0\x04MQTT\x04\x02\0\x3c".to_vec();
        bytes_field(client_id, &mut body);
        client.send(&packet(0x10, &body));
        assert_eq!(client.resumed(Duration::from_secs(5)), Some(false));
        client
    };
    let mut reader = clean(b"clean-reader");
    reader.subscribe(V311, b"clean/t", 2);
    let mut writer = clean(b"clean-writer");
    let mut other = Client::connected(&broker, V311, b"clean-other");
    other.send(&retained(publish(V311, 1, b"clean/other", 1, b"held")));
    assert!(broker.held(PREPARED, 1).is_some(), "the store waits");
    for id in 1..=100u16 {
        let qos = 1 + (id % 2) as u8;
        writer.send(&publish(V311, qos, b"clean/t", id, b"owned"));
        let id = id.to_be_bytes().to_vec();
        let answer = Read1::Packet(0x30 + 0x10 * qos, id.clone());
        assert_eq!(writer.read(Duration::from_secs(5)), answer);
        if qos == 2 {
            writer.send(&packet(0x62, &id));
            let end = Read1::Packet(0x70, id);
            assert_eq!(writer.read(Duration::from_secs(5)), end);
        }
        let delivery = reader.read(Duration::from_secs(5));
        assert!(delivered(&delivery, qos), "{delivery:02x?}");
        if qos == 2 {
            complete_qos2(&mut reader, &delivery);
        } else {
            let id = legacy_packet_id(&delivery).expect("its identifier");
            reader.send(&packet(0x40, &id));
        }
    }
    broker.release(PREPARED);
}
