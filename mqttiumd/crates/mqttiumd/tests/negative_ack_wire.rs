//! A subscriber's negative acknowledgements read on the wire, at MQTT 5.0
//! (MQTT-4.4.0-2): a PUBACK or PUBREC with a Reason Code of 0x80 or more
//! finishes the delivery, so it is never retransmitted, and a negative
//! PUBREC is answered by no PUBREL.
//!
//! A real executable over loopback TCP with a minimal client written here
//! (the same as `unsubscribe_wire.rs`), whose decoder is independent of the
//! product codec. Native witnesses of the conformance gate: a message
//! `conformance-guard: <name>` names what must hold before a claim is
//! graded, `conformance-assert: <name>` the claim's own observation. Every
//! "nothing else" is read up to a positive marker.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-unsubscribe-{name}-{}-{}",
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
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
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

/// The Packet Identifiers of the outbound claims, and the number of
/// obligations, of the session of `client_id` in the running broker's
/// SQLite store, read every 20 ms for at most 5 s until `done` holds; the
/// last reading either way.
fn store_until(
    broker: &Broker,
    client_id: &str,
    done: impl Fn(&[u16], usize) -> bool,
) -> (Vec<u16>, usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&broker.dir.join("store.sqlite"))
            .expect("inspect the store");
        let session = state
            .sessions
            .iter()
            .find(|(_, record)| record.client_id == client_id.as_bytes())
            .map(|(id, _)| *id)
            .expect("the session is stored");
        let claims: Vec<u16> = state
            .outbound
            .values()
            .filter(|r| r.target == session)
            .map(|r| r.packet_id.get())
            .collect();
        let obligations = state
            .obligations
            .values()
            .filter(|r| r.target == session)
            .count();
        if done(&claims, obligations) || Instant::now() >= deadline {
            return (claims, obligations);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A persistent MQTT 5 subscriber of `neg/+` at `qos` and of `barrier` at
/// QoS 1, and a publisher. The publisher's message on `neg/a` is read as a
/// first send; returns its identifier.
fn first_send(broker: &Broker, name: &str, qos: u8) -> (Client, Client, u16) {
    let (mut subscriber, _) = Client::connect(broker.addr, V5, name, false);
    subscriber.subscribe(1, "neg/+", qos);
    subscriber.subscribe(2, "barrier", 1);
    let (mut publisher, _) = Client::connect(broker.addr, V5, &format!("{name}-pub"), true);
    publisher.publish(10, "neg/a", b"refused", qos);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && first & 0x08 == 0 && (first >> 1) & 3 == qos,
        "conformance-guard: first-send (a first QoS {qos} PUBLISH, got {first:#04x})"
    );
    assert_eq!(
        (read.topic.as_str(), read.payload.as_slice()),
        ("neg/a", &b"refused"[..]),
        "conformance-guard: first-send"
    );
    let packet_id = read.packet_id.expect("conformance-guard: first-send");
    (subscriber, publisher, packet_id)
}

/// Disconnects, resumes the session (Session Present 1) and publishes a
/// marker on `barrier`. Returns whether the first PUBLISH the subscriber
/// reads is that marker, not a retransmission of `neg/a`, and what it read.
fn resume_reads_the_marker_first(
    broker: &Broker,
    subscriber: Client,
    publisher: &mut Client,
    name: &str,
) -> (bool, String) {
    subscriber.disconnect();
    let (mut subscriber, present) = Client::connect(broker.addr, V5, name, false);
    assert!(present, "conformance-guard: session-resumed");
    publisher.publish(11, "barrier", b"marker", 1);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    let marker = first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker";
    if marker {
        subscriber.ack(0x40, read.packet_id.expect("a QoS 1 marker"));
        subscriber.ping();
    }
    (
        marker,
        format!("the first PUBLISH after resuming is {first:#04x} {read:?}"),
    )
}

/// A persistent MQTT 5 subscriber of `neg/+` at `qos` and of `barrier` at
/// QoS 1, and a publisher. Two messages on `neg/a` ("refused") and `neg/b`
/// ("kept") are read as first sends; returns their distinct identifiers.
fn two_first_sends(broker: &Broker, name: &str, qos: u8) -> (Client, Client, u16, u16) {
    let (mut subscriber, _) = Client::connect(broker.addr, V5, name, false);
    subscriber.subscribe(1, "neg/+", qos);
    subscriber.subscribe(2, "barrier", 1);
    let (mut publisher, _) = Client::connect(broker.addr, V5, &format!("{name}-pub"), true);
    publisher.publish(10, "neg/a", b"refused", qos);
    publisher.publish(11, "neg/b", b"kept", qos);
    let mut refused_id = None;
    let mut kept_id = None;
    for _ in 0..2 {
        let (first, body) = subscriber.read();
        let read = subscriber.decode_publish(first, &body);
        assert!(
            first & 0xf0 == 0x30 && first & 0x08 == 0 && (first >> 1) & 3 == qos,
            "conformance-guard: first-send (a first QoS {qos} PUBLISH, got {first:#04x})"
        );
        let id = read.packet_id.expect("conformance-guard: first-send");
        match (read.topic.as_str(), read.payload.as_slice()) {
            ("neg/a", b"refused") => refused_id = Some(id),
            ("neg/b", b"kept") => kept_id = Some(id),
            other => panic!("conformance-guard: first-send (unexpected {other:?})"),
        }
    }
    let refused_id = refused_id.expect("conformance-guard: first-send (neg/a)");
    let kept_id = kept_id.expect("conformance-guard: first-send (neg/b)");
    assert_ne!(
        refused_id, kept_id,
        "conformance-guard: distinct-identifiers"
    );
    (subscriber, publisher, refused_id, kept_id)
}

#[test]
fn a_negative_puback_finishes_the_delivery_so_it_is_not_sent_again() {
    for (label, reason) in [("r80", 0x80u8), ("r97", 0x97u8)] {
        let broker = Broker::start(&format!("negative-puback-{label}"));
        let name = format!("neg-puback-{label}");
        let (mut subscriber, mut publisher, refused_id, kept_id) =
            two_first_sends(&broker, &name, 1);
        let [high, low] = refused_id.to_be_bytes();
        subscriber.send(&[0x40, 3, high, low, reason]);
        subscriber.ping();
        let live_work = store_until(&broker, &name, |claims, obligations| {
            claims == [kept_id] && obligations == 1
        });
        assert_eq!(
            live_work,
            (vec![kept_id], 1),
            "conformance-assert: negative-puback-retires (reason {reason:#04x}: before disconnect, expected only kept {kept_id} and 1 obligation, got {live_work:?})"
        );
        subscriber.disconnect();
        let (mut resumed, present) = Client::connect(broker.addr, V5, &name, false);
        assert!(present, "conformance-guard: session-resumed ({label})");
        publisher.publish(12, "barrier", b"marker", 1);
        let mut before_barrier = Vec::new();
        let marker_id = loop {
            let (first, body) = resumed.read();
            let read = resumed.decode_publish(first, &body);
            if first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker" {
                break read.packet_id.expect("a QoS 1 marker");
            }
            before_barrier.push((first, read));
        };
        assert!(
            before_barrier.len() == 1
                && before_barrier[0].0 & 0xf0 == 0x30
                && before_barrier[0].0 & 0x08 == 0x08
                && (before_barrier[0].0 >> 1) & 3 == 1
                && before_barrier[0].1.topic == "neg/b"
                && before_barrier[0].1.payload == b"kept"
                && before_barrier[0].1.packet_id == Some(kept_id),
            "conformance-assert: negative-puback-retires (reason {reason:#04x}, refused {refused_id}, expected only kept {kept_id} replayed before barrier, saw {before_barrier:?})"
        );
        resumed.ack(0x40, kept_id);
        resumed.ack(0x40, marker_id);
        resumed.ping();
        let work = store_until(&broker, &name, |claims, obligations| {
            claims.is_empty() && obligations == 0
        });
        assert_eq!(
            work,
            (vec![], 0),
            "conformance-assert: negative-puback-retires (reason {reason:#04x}: refused delivery remained in store: {work:?})"
        );
    }
}

#[test]
fn a_negative_pubrec_is_answered_by_no_pubrel() {
    for (label, reason) in [("r80", 0x80u8), ("r97", 0x97u8)] {
        let broker = Broker::start(&format!("negative-pubrec-pubrel-{label}"));
        let name = format!("neg-pubrel-{label}");
        let (mut subscriber, mut publisher, packet_id) = first_send(&broker, &name, 2);
        let [high, low] = packet_id.to_be_bytes();
        subscriber.send(&[0x50, 3, high, low, reason]);
        // Rounds of PINGREQ over about a second: neither a retransmitted PUBLISH
        // (for `packet_id` or any other) nor a PUBREL may be sent.
        let read = subscriber.ping_rounds(20, |first, _| first == 0x62 || first & 0xf0 == 0x30);
        let retransmit = read.iter().find_map(|(first, body)| {
            (*first & 0xf0 == 0x30).then(|| subscriber.decode_publish(*first, body))
        });
        assert!(
            retransmit.is_none() && read.iter().all(|(first, _)| *first != 0x62),
            "conformance-assert: negative-pubrec-no-pubrel (reason {reason:#04x}, refused packet_id {packet_id}; retransmit {retransmit:?}; read {read:02x?})"
        );
        let (marker, seen) =
            resume_reads_the_marker_first(&broker, subscriber, &mut publisher, &name);
        assert!(
            marker,
            "conformance-assert: negative-pubrec-no-pubrel (reason {reason:#04x}, after resume for refused packet_id {packet_id}: {seen})"
        );
        let work = store_until(&broker, &name, |claims, obligations| {
            claims.is_empty() && obligations == 0
        });
        assert_eq!(
            work,
            (vec![], 0),
            "conformance-assert: negative-pubrec-no-pubrel (reason {reason:#04x}, refused delivery remained in store: {work:?})"
        );
    }
}

#[test]
fn a_negative_pubrec_finishes_the_delivery_so_it_is_not_sent_again() {
    for (label, reason) in [("r80", 0x80u8), ("r97", 0x97u8)] {
        let broker = Broker::start(&format!("negative-pubrec-{label}"));
        let name = format!("neg-pubrec-{label}");
        let (mut subscriber, mut publisher, refused_id, kept_id) =
            two_first_sends(&broker, &name, 2);
        let [high, low] = refused_id.to_be_bytes();
        subscriber.send(&[0x50, 3, high, low, reason]);
        subscriber.ping();
        let live_work = store_until(&broker, &name, |claims, obligations| {
            claims == [kept_id] && obligations == 1
        });
        assert_eq!(
            live_work,
            (vec![kept_id], 1),
            "conformance-assert: negative-pubrec-retires (reason {reason:#04x}: before disconnect, expected only kept {kept_id} and 1 obligation, got {live_work:?})"
        );
        subscriber.disconnect();
        let (mut resumed, present) = Client::connect(broker.addr, V5, &name, false);
        assert!(present, "conformance-guard: session-resumed ({label})");
        publisher.publish(12, "barrier", b"marker", 1);
        let mut before_barrier = Vec::new();
        let marker_id = loop {
            let (first, body) = resumed.read();
            let read = resumed.decode_publish(first, &body);
            if first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker" {
                break read.packet_id.expect("a QoS 1 marker");
            }
            before_barrier.push((first, read));
        };
        assert!(
            before_barrier.len() == 1
                && before_barrier[0].0 & 0xf0 == 0x30
                && before_barrier[0].0 & 0x08 == 0x08
                && (before_barrier[0].0 >> 1) & 3 == 2
                && before_barrier[0].1.topic == "neg/b"
                && before_barrier[0].1.payload == b"kept"
                && before_barrier[0].1.packet_id == Some(kept_id),
            "conformance-assert: negative-pubrec-retires (reason {reason:#04x}, refused {refused_id}, expected only kept {kept_id} replayed before barrier, saw {before_barrier:?})"
        );
        resumed.ack(0x40, marker_id);
        resumed.ack(0x50, kept_id);
        let pubrel = resumed.ping_rounds(40, |first, _| first == 0x62);
        assert!(
            pubrel
                .iter()
                .any(|(first, body)| *first == 0x62 && body[..2] == kept_id.to_be_bytes()),
            "conformance-guard: kept-pubrel ({pubrel:02x?})"
        );
        resumed.ack(0x70, kept_id);
        resumed.ping();
        let work = store_until(&broker, &name, |claims, obligations| {
            claims.is_empty() && obligations == 0
        });
        assert_eq!(
            work,
            (vec![], 0),
            "conformance-assert: negative-pubrec-retires (reason {reason:#04x}: refused delivery remained in store: {work:?})"
        );
    }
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
