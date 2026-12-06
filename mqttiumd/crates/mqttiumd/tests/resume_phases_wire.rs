//! A sender's QoS 1 and QoS 2 phases across a resumed session, read on the
//! wire at MQTT 5.0 and MQTT 3.1.1 (design 1 of lot 13): messages stored
//! for an offline persistent session, their first sends (DUP 0, unused
//! identifiers), the PUBREL answering a PUBREC, and, after a broker
//! restart on the same store, the resent PUBLISH and PUBREL with their
//! original identifiers, the PUBREL phase never sent again as a PUBLISH.
//! The store is inspected after the handshakes end.
//!
//! A real executable over loopback TCP with a minimal client written here
//! (as in `unsubscribe_wire.rs`), whose decoder is independent of the
//! product codec. Native witnesses of the conformance gate: a message
//! `conformance-guard: <name>` names what must hold before a claim is
//! graded, `conformance-assert: <name>` the claim's own observation. Every
//! "nothing else" is read up to a positive marker, a fresh publication.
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
        "mqttiumd-resume-{name}-{}-{}",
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
    /// `clean`. Returns the client and the Session Present flag.
    fn connect(addr: SocketAddr, level: u8, id: &str, clean: bool) -> (Self, bool) {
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
        (client, connack[0] & 1 == 1)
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

    /// Rounds of PINGREQ, each read up to its PINGRESP, 50 ms apart: at
    /// most `rounds`, or until a packet read satisfies `wanted`. Returns the
    /// packets other than PINGRESP. The broker may answer a PINGREQ before a
    /// packet that waits for a store commit (a PUBREL), so a single PINGRESP
    /// is no fence for it; every round ends on a positive marker, never on a
    /// read that times out.
    fn ping_rounds(
        &mut self,
        rounds: usize,
        wanted: impl Fn(u8, &[u8]) -> bool,
    ) -> Vec<(u8, Vec<u8>)> {
        let mut read = Vec::new();
        for _ in 0..rounds {
            self.send(&[0xc0, 0]);
            loop {
                let (first, body) = self.read();
                if first == 0xd0 {
                    break;
                }
                read.push((first, body));
            }
            if read.iter().any(|(first, body)| wanted(*first, body)) {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        read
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

/// Publishes `marker` on `t/m` and reads everything the subscriber gets up
/// to that fresh PUBLISH, which it acknowledges. Returns what came before.
fn read_up_to_marker(
    subscriber: &mut Client,
    publisher: &mut Client,
    packet_id: u16,
    marker: &[u8],
) -> Vec<(u8, Vec<u8>)> {
    publisher.publish(packet_id, "t/m", marker, 1);
    let mut before = Vec::new();
    loop {
        let (first, body) = subscriber.read();
        if first & 0xf0 == 0x30 {
            let read = subscriber.decode_publish(first, &body);
            if read.topic == "t/m" && read.payload == marker {
                subscriber.ack(0x40, read.packet_id.expect("a QoS 1 marker"));
                return before;
            }
        }
        before.push((first, body));
        assert!(
            before.len() <= 8,
            "conformance-guard: marker-reached ({before:02x?})"
        );
    }
}

fn resumed_sender(level: u8) {
    let dir = temp_dir(&format!("phases-{level}"));
    let id = "phases";
    let broker = Broker::start(&dir);
    // A persistent QoS 2 subscription, then the client goes away.
    let (mut subscriber, _) = Client::connect(broker.addr, level, id, false);
    subscriber.subscribe(1, "t/+", 2);
    subscriber.disconnect();
    // Offline: A at QoS 1, B and C at QoS 2, each acknowledged to the
    // publisher with the publisher's own identifier.
    let (mut publisher, _) = Client::connect(broker.addr, level, "phases-pub", true);
    publisher.publish(21, "t/a", b"A", 1);
    publisher.publish(22, "t/b", b"B", 2);
    publisher.publish(23, "t/c", b"C", 2);

    // Resume 1: the three stored messages are first sends, before a marker.
    let (mut subscriber, present) = Client::connect(broker.addr, level, id, false);
    assert!(present, "conformance-guard: session-resumed");
    let first = read_up_to_marker(&mut subscriber, &mut publisher, 24, b"m1");
    let sends: Vec<_> = first
        .iter()
        .filter(|(first, _)| first & 0xf0 == 0x30)
        .map(|(first, body)| (*first, subscriber.decode_publish(*first, body)))
        .collect();
    let find = |sends: &[(u8, Publish)], topic: &str| {
        sends
            .iter()
            .find(|(_, read)| read.topic == topic)
            .map(|(first, read)| (*first, read.packet_id))
    };
    let (a, b, c) = (
        find(&sends, "t/a"),
        find(&sends, "t/b"),
        find(&sends, "t/c"),
    );
    assert!(
        sends.len() == 3 && a.is_some() && b.is_some() && c.is_some(),
        "conformance-assert: offline-messages-stored (before the marker: {first:02x?})"
    );
    let ((a_first, a_id), (b_first, b_id), (c_first, c_id)) = (a.unwrap(), b.unwrap(), c.unwrap());
    let (a_id, b_id, c_id) = (a_id.unwrap(), b_id.unwrap(), c_id.unwrap());
    assert!(
        a_id != b_id && b_id != c_id && a_id != c_id,
        "conformance-assert: distinct-identifiers (A {a_id}, B {b_id}, C {c_id})"
    );
    assert_eq!(
        a_first, 0x32,
        "conformance-assert: qos1-first-send (A's first send has QoS 1 and DUP 0)"
    );
    assert!(
        b_first == 0x34 && c_first == 0x34,
        "conformance-assert: qos2-first-send (B {b_first:#04x}, C {c_first:#04x}: QoS 2 and DUP 0)"
    );
    // PUBREC(B) only: the PUBREL carries B's identifier; nothing is sent
    // again on this connection.
    subscriber.ack(0x50, b_id);
    let read = subscriber.ping_rounds(40, |first, _| first == 0x62);
    assert!(
        read.iter()
            .any(|(first, body)| *first == 0x62 && body[..2] == b_id.to_be_bytes()),
        "conformance-assert: pubrel-same-identifier (expected PUBREL({b_id}), read {read:02x?})"
    );
    assert_eq!(
        read.len(),
        1,
        "nothing else, no resend within the connection: {read:02x?}"
    );
    subscriber.disconnect();
    publisher.disconnect();
    broker.stop();

    // Resume 2, after a restart on the same store: A and C sent again as
    // DUP PUBLISH, B as PUBREL, each with its original identifier.
    let broker = Broker::start(&dir);
    let (mut subscriber, present) = Client::connect(broker.addr, level, id, false);
    assert!(present, "conformance-guard: session-resumed");
    let (mut publisher, _) = Client::connect(broker.addr, level, "phases-pub", true);
    let again = read_up_to_marker(&mut subscriber, &mut publisher, 25, b"m2");
    let resent: Vec<_> = again
        .iter()
        .filter(|(first, _)| first & 0xf0 == 0x30)
        .map(|(first, body)| (*first, subscriber.decode_publish(*first, body)))
        .collect();
    let pubrels: Vec<u16> = again
        .iter()
        .filter(|(first, _)| *first == 0x62)
        .map(|(_, body)| u16::from_be_bytes([body[0], body[1]]))
        .collect();
    assert!(
        find(&resent, "t/b").is_none(),
        "conformance-assert: pubrel-phase-not-republished (resent after the restart: {again:02x?})"
    );
    assert!(
        find(&resent, "t/c").is_some_and(|(first, _)| first == 0x3c),
        "conformance-assert: unacknowledged-publish-resent (C is sent again as DUP: {again:02x?})"
    );
    assert!(
        find(&resent, "t/a") == Some((0x3a, Some(a_id)))
            && find(&resent, "t/c") == Some((0x3c, Some(c_id)))
            && pubrels == [b_id]
            && again.len() == 3,
        "conformance-assert: resent-with-original-identifiers (A {a_id}, PUBREL B {b_id}, C {c_id}; read {again:02x?})"
    );
    for (_, read) in &resent {
        let payload: &[u8] = if read.topic == "t/a" { b"A" } else { b"C" };
        assert_eq!(read.payload, payload, "the original payload");
    }
    // Every exchange ends: then nothing of it is durable.
    subscriber.ack(0x40, a_id);
    subscriber.ack(0x70, b_id);
    subscriber.ack(0x50, c_id);
    let (first, body) = subscriber.read();
    assert!(
        first == 0x62 && body[..2] == c_id.to_be_bytes(),
        "PUBREL(C) {first:#04x} {body:02x?}"
    );
    subscriber.ack(0x70, c_id);
    subscriber.ping();
    subscriber.disconnect();
    publisher.disconnect();
    broker.stop();
    assert_eq!(
        durable_work(&dir, id),
        (0, 0),
        "no outbound claim or obligation of the session is left"
    );
    // And a last resume reads a fresh marker first.
    let broker = Broker::start(&dir);
    let (mut subscriber, present) = Client::connect(broker.addr, level, id, false);
    assert!(present, "the session is still there");
    let (mut publisher, _) = Client::connect(broker.addr, level, "phases-pub", true);
    let before = read_up_to_marker(&mut subscriber, &mut publisher, 26, b"m3");
    assert!(
        before.is_empty(),
        "nothing old is sent again: {before:02x?}"
    );
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_resumed_sender_continues_each_phase_with_its_original_identifier_v5() {
    resumed_sender(V5);
}

#[test]
fn a_resumed_sender_continues_each_phase_with_its_original_identifier_v311() {
    resumed_sender(V311);
}

/// A QoS 1 delivery whose PUBLISH was sent, with a Message Expiry
/// Interval of 1 s, is not acknowledged; the subscriber goes away for 2.5 s
/// and resumes: the delivery is sent again (DUP 1), not expired.
#[test]
fn a_sent_publish_is_not_expired_on_resume() {
    let dir = temp_dir("sent-expiry");
    let broker = Broker::start(&dir);
    let (mut subscriber, _) = Client::connect(broker.addr, V5, "sent-expiry", false);
    subscriber.subscribe(1, "t/+", 1);
    let (mut publisher, _) = Client::connect(broker.addr, V5, "sent-expiry-pub", true);
    let mut body = Vec::new();
    text("t/x", &mut body);
    body.extend_from_slice(&31u16.to_be_bytes());
    body.extend_from_slice(&[5, 0x02, 0, 0, 0, 1]);
    body.extend_from_slice(b"short-lived");
    publisher.send(&packet(0x32, &body));
    let (first, _) = publisher.read();
    assert_eq!(first, 0x40, "conformance-guard: publisher-puback");
    let (first, body) = subscriber.read();
    assert!(
        first == 0x32 && subscriber.decode_publish(first, &body).payload == b"short-lived",
        "conformance-guard: first-send ({first:02x} {body:02x?})"
    );
    // Gone without acknowledging; back after the interval has passed.
    drop(subscriber);
    std::thread::sleep(Duration::from_millis(2500));
    let (mut subscriber, present) = Client::connect(broker.addr, V5, "sent-expiry", false);
    assert!(present, "conformance-guard: session-resumed");
    let before = read_up_to_marker(&mut subscriber, &mut publisher, 32, b"m1");
    let resent = before.iter().any(|(first, body)| {
        *first == 0x3a && subscriber.decode_publish(*first, body).payload == b"short-lived"
    });
    assert!(
        resent,
        "conformance-assert: sent-publish-not-expired (before the marker: {before:02x?})"
    );
}

/// Publishes `payload` at QoS 2 with a Message Expiry Interval of 1 s and
/// completes the publisher's side of the exchange.
/// The Message Expiry Interval of `publish_qos2_expiring`, in seconds: long
/// enough for a first send behind a stalled disk sync, and waited out in
/// full from an instant the broker's reception precedes.
const EXPIRY_SECONDS: u64 = 4;

fn publish_qos2_expiring(publisher: &mut Client, packet_id: u16, topic: &str, payload: &[u8]) {
    let mut body = Vec::new();
    text(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.extend_from_slice(&[5, 0x02, 0, 0, 0, EXPIRY_SECONDS as u8]);
    body.extend_from_slice(payload);
    publisher.send(&packet(0x34, &body));
    let (first, pubrec) = publisher.read();
    assert!(
        first == 0x50
            && pubrec[..2] == packet_id.to_be_bytes()
            && (pubrec.len() == 2 || pubrec[2] < 0x80),
        "conformance-guard: publisher-pubrec ({first:02x} {pubrec:02x?})"
    );
    publisher.ack(0x62, packet_id);
    let (first, _) = publisher.read();
    assert_eq!(first, 0x70, "conformance-guard: publisher-pubcomp");
}

/// The QoS 2 sender of MQTT-4.3.3-7. Two QoS 2 deliveries with a Message
/// Expiry Interval of `EXPIRY_SECONDS` are sent to a persistent subscriber:
/// it answers neither PUBLISH X nor (after its PUBREC and the PUBREL) the
/// release of Y, and resumes once the interval has run out from the end of
/// the publisher's exchanges, which the broker's reception of both
/// precedes. X is sent again as a DUP PUBLISH and the PUBREL of Y again:
/// neither is expired, both before a fresh marker. Every wait for the
/// broker is a positive one with a generous patience; only the expiry is
/// timed, and from below.
#[test]
fn a_sent_qos2_publish_is_not_expired_on_resume() {
    let dir = temp_dir("sent-expiry-qos2");
    let broker = Broker::start(&dir);
    let patience = Some(Duration::from_secs(30));
    let (mut subscriber, _) = Client::connect(broker.addr, V5, "sent-expiry-2", false);
    subscriber.stream.set_read_timeout(patience).unwrap();
    subscriber.subscribe(1, "t/+", 2);
    let (mut publisher, _) = Client::connect(broker.addr, V5, "sent-expiry-2-pub", true);
    publisher.stream.set_read_timeout(patience).unwrap();
    publish_qos2_expiring(&mut publisher, 41, "t/x", b"x-short-lived");
    publish_qos2_expiring(&mut publisher, 42, "t/y", b"y-short-lived");
    let expired_at = Instant::now() + Duration::from_secs(EXPIRY_SECONDS);
    let mut sent = Vec::new();
    for _ in 0..2 {
        let (first, body) = subscriber.read();
        assert_eq!(
            first, 0x34,
            "conformance-guard: first-send ({first:02x} {body:02x?})"
        );
        let read = subscriber.decode_publish(first, &body);
        sent.push((read.payload, read.packet_id.expect("a QoS 2 PUBLISH")));
    }
    let id_of = |payload: &[u8]| {
        sent.iter()
            .find(|(p, _)| p == payload)
            .map(|(_, id)| *id)
            .expect("conformance-guard: both sent")
    };
    let (x_id, y_id) = (id_of(b"x-short-lived"), id_of(b"y-short-lived"));
    // Y reaches its PUBREL phase; X stays unacknowledged.
    subscriber.ack(0x50, y_id);
    let read = subscriber.ping_rounds(400, |first, _| first == 0x62);
    assert!(
        read.iter()
            .any(|(first, body)| *first == 0x62 && body[..2] == y_id.to_be_bytes()),
        "conformance-guard: pubrel-sent ({read:02x?})"
    );
    // Gone without acknowledging; back after the interval has passed.
    drop(subscriber);
    std::thread::sleep(
        (expired_at + Duration::from_millis(500)).saturating_duration_since(Instant::now()),
    );
    let (mut subscriber, present) = Client::connect(broker.addr, V5, "sent-expiry-2", false);
    subscriber.stream.set_read_timeout(patience).unwrap();
    assert!(present, "conformance-guard: session-resumed");
    let before = read_up_to_marker(&mut subscriber, &mut publisher, 43, b"m1");
    let resent = before.iter().any(|(first, body)| {
        *first == 0x3c && {
            let read = subscriber.decode_publish(*first, body);
            read.payload == b"x-short-lived" && read.packet_id == Some(x_id)
        }
    });
    assert!(
        resent,
        "conformance-assert: sent-qos2-publish-not-expired (before the marker: {before:02x?})"
    );
    let released = before.iter().any(|(first, body)| {
        *first == 0x62
            && body.len() >= 2
            && body[..2] == y_id.to_be_bytes()
            && (body.len() == 2 || body[2] == 0x00)
    });
    assert!(
        released,
        "conformance-assert: released-qos2-not-expired (expected PUBREL({y_id}) with implicit or explicit success 0x00; before the marker: {before:02x?})"
    );
    // The released QoS 2 claim must still survive in the durable store until
    // the matching PUBCOMP is sent and processed.
    let claims_of = |dir: &Path| -> Vec<u16> {
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite"))
            .expect("inspect the store");
        let session = state
            .sessions
            .iter()
            .find(|(_, record)| record.client_id == b"sent-expiry-2")
            .map(|(id, _)| *id)
            .expect("the session is stored");
        state
            .outbound
            .values()
            .filter(|r| r.target == session)
            .map(|r| r.packet_id.get())
            .collect()
    };
    let before_pubcomp = claims_of(&dir);
    assert!(
        before_pubcomp.contains(&y_id),
        "conformance-assert: released-qos2-not-expired (claim {y_id} disappeared before PUBCOMP: {before_pubcomp:?})"
    );
    subscriber.ack(0x70, y_id);
    subscriber.ping();
    let deadline = Instant::now() + Duration::from_secs(30);
    let after_pubcomp = loop {
        let claims = claims_of(&dir);
        if !claims.contains(&y_id) || Instant::now() >= deadline {
            break claims;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(
        !after_pubcomp.contains(&y_id),
        "conformance-assert: released-qos2-not-expired (claim {y_id} remained after PUBCOMP: {after_pubcomp:?})"
    );
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// MQTT-4.3.3-5: a QoS 2 delivery reaches its PUBREL, which the subscriber
/// reads and does not answer with PUBCOMP; it goes away and resumes on the
/// same broker process. The PUBREL is sent again within forty PINGREQ
/// rounds: it was still unacknowledged. After the PUBCOMP, nothing of it comes again.
#[test]
fn an_unanswered_pubrel_is_sent_again_on_resume() {
    let dir = temp_dir("pubrel-kept");
    let broker = Broker::start(&dir);
    let (mut subscriber, _) = Client::connect(broker.addr, V5, "pubrel-kept", false);
    subscriber.subscribe(1, "t/+", 2);
    let (mut publisher, _) = Client::connect(broker.addr, V5, "pubrel-kept-pub", true);
    publisher.publish(51, "t/r", b"R", 2);
    let (first, body) = subscriber.read();
    assert_eq!(
        first, 0x34,
        "conformance-guard: first-send ({first:02x} {body:02x?})"
    );
    let r_id = subscriber
        .decode_publish(first, &body)
        .packet_id
        .expect("a QoS 2 PUBLISH");
    subscriber.ack(0x50, r_id);
    let read = subscriber.ping_rounds(40, |first, _| first == 0x62);
    assert!(
        read.iter()
            .any(|(first, body)| *first == 0x62 && body[..2] == r_id.to_be_bytes()),
        "conformance-guard: pubrel-sent ({read:02x?})"
    );
    drop(subscriber);
    let (mut subscriber, present) = Client::connect(broker.addr, V5, "pubrel-kept", false);
    assert!(present, "conformance-guard: session-resumed");
    // Forty PINGREQ rounds, each ended by its PINGRESP: a PUBREL held back
    // would also hold every later delivery, so no marker is awaited here.
    let again = subscriber.ping_rounds(40, |first, body| {
        first == 0x62 && body[..2] == r_id.to_be_bytes()
    });
    assert!(
        again
            .iter()
            .any(|(first, body)| *first == 0x62 && body[..2] == r_id.to_be_bytes()),
        "conformance-assert: pubrel-unacknowledged-until-pubcomp (in 40 rounds: {again:02x?})"
    );
    subscriber.ack(0x70, r_id);
    let after = read_up_to_marker(&mut subscriber, &mut publisher, 53, b"m2");
    assert!(after.is_empty(), "nothing after the PUBCOMP: {after:02x?}");
    broker.stop();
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
