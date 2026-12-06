//! UNSUBSCRIBE read on the wire, at MQTT 5.0 and MQTT 3.1.1: what a
//! subscriber observes about a delivery already started, a publication
//! after the UNSUBACK, and the UNSUBACK itself (MQTT-3.10.4-2, -3, -5 and
//! MQTT 5.0 MQTT-3.11.3-2).
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. These are the native
//! witnesses of the conformance gate (`conformance/claims.json`): a message
//! `conformance-guard: <name>` names what must hold before a claim is
//! graded, `conformance-assert: <name>` the claim's own observation. No
//! assertion rests on a read that times out: every "nothing else" is read
//! up to a positive marker (PINGRESP, or a publication on a barrier topic).
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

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

    fn unsubscribe(&mut self, packet_id: u16, filters: &[&str]) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        for filter in filters {
            text(filter, &mut body);
        }
        self.send(&packet(0xa2, &body));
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

/// The subscriber's persistent session, subscribed to `old/+` at `qos` and
/// to `barrier` at QoS 1, with a publisher on its own connection.
fn subscribed(broker: &Broker, level: u8, name: &str, qos: u8) -> (Client, Client) {
    let (mut subscriber, _) = Client::connect(broker.addr, level, name, false);
    subscriber.subscribe(1, "old/+", qos);
    subscriber.subscribe(2, "barrier", 1);
    let (publisher, _) = Client::connect(broker.addr, level, &format!("{name}-pub"), true);
    (subscriber, publisher)
}

/// Reads the first send of the publication on `old/a`, then UNSUBSCRIBEs
/// from `old/+` (identifier 0x1234) and reads its UNSUBACK. Returns the
/// subscriber's identifier of the started delivery.
fn start_then_unsubscribe(subscriber: &mut Client, publisher: &mut Client, qos: u8) -> u16 {
    publisher.publish(10, "old/a", b"started", qos);
    let (first, body) = subscriber.read();
    let started = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && first & 0x08 == 0 && (first >> 1) & 3 == qos,
        "conformance-guard: first-send (a first QoS {qos} PUBLISH, got {first:#04x})"
    );
    assert_eq!(
        (started.topic.as_str(), started.payload.as_slice()),
        ("old/a", &b"started"[..]),
        "conformance-guard: first-send"
    );
    let packet_id = started.packet_id.expect("conformance-guard: first-send");
    subscriber.unsubscribe(0x1234, &["old/+"]);
    let (first, unsuback) = subscriber.read();
    assert!(
        first == 0xb0 && unsuback[..2] == [0x12, 0x34],
        "conformance-guard: unsuback ({first:#04x} {unsuback:02x?})"
    );
    if subscriber.level == V5 {
        assert_eq!(
            unsuback[2..],
            [0, 0],
            "conformance-guard: unsuback (the filter was removed)"
        );
    }
    packet_id
}

fn unsubscribe_lets_a_started_qos2_delivery_reach_pubrel(level: u8) {
    let broker = Broker::start(&format!("qos2-{level}"));
    let (mut subscriber, mut publisher) = subscribed(&broker, level, "started-qos2", 2);
    let packet_id = start_then_unsubscribe(&mut subscriber, &mut publisher, 2);
    let (claims, _) = store_until(&broker, "started-qos2", |claims, _| {
        claims.contains(&packet_id)
    });
    assert!(
        claims.contains(&packet_id),
        "the started claim is durable after the UNSUBACK: {claims:?}"
    );
    // The exchange started before the UNSUBSCRIBE goes on: a successful
    // PUBREC is answered by the PUBREL of the same identifier, and by nothing
    // else, within rounds of PINGREQ.
    subscriber.ack(0x50, packet_id);
    let read = subscriber.ping_rounds(40, |first, _| first == 0x62);
    assert!(
        read.len() == 1
            && read[0].0 == 0x62
            && read[0].1[..2] == packet_id.to_be_bytes()
            && (read[0].1.len() == 2 || read[0].1[2] == 0),
        "conformance-assert: started-qos2-completes (expected PUBREL({packet_id}) with success, \
         read {read:02x?})"
    );
    // Disconnect BEFORE PUBCOMP and resume with Clean Start / Clean Session 0:
    // the broker must still hold the unsubscribed exchange and replay the
    // same-ID PUBREL until PUBCOMP retires it.
    subscriber.disconnect();
    let (mut resumed, present) = Client::connect(broker.addr, level, "started-qos2", false);
    assert!(present, "conformance-guard: session-resumed");
    let replayed = resumed.ping_rounds(40, |first, _| first == 0x62);
    assert!(
        replayed.len() == 1
            && replayed[0].0 == 0x62
            && replayed[0].1[..2] == packet_id.to_be_bytes()
            && (replayed[0].1.len() == 2 || replayed[0].1[2] == 0),
        "conformance-assert: started-qos2-completes (after disconnect before PUBCOMP, expected same-ID PUBREL({packet_id}) replay, read {replayed:02x?})"
    );
    resumed.ack(0x70, packet_id);
    resumed.ping();
    let work = store_until(&broker, "started-qos2", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        work,
        (vec![], 0),
        "conformance-assert: started-qos2-completes (completed delivery left durable work: {work:?})"
    );
}

fn unsubscribe_lets_a_started_qos1_delivery_finish_with_its_puback(level: u8) {
    let broker = Broker::start(&format!("qos1-{level}"));
    let (mut subscriber, mut publisher) = subscribed(&broker, level, "started-qos1", 1);
    let packet_id = start_then_unsubscribe(&mut subscriber, &mut publisher, 1);
    // Before its PUBACK the started delivery is still a durable claim.
    let (claims, _) = store_until(&broker, "started-qos1", |claims, _| {
        claims.contains(&packet_id)
    });
    assert!(
        claims.contains(&packet_id),
        "the started claim is durable after the UNSUBACK: {claims:?}"
    );
    // The PUBACK after the UNSUBACK retires the started delivery WHILE STILL
    // CONNECTED (not only on disconnect), and resuming yields the fresh marker.
    subscriber.ack(0x40, packet_id);
    subscriber.ping();
    let retired_connected = store_until(&broker, "started-qos1", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        retired_connected,
        (vec![], 0),
        "conformance-assert: started-qos1-completes (claim was not retired while connected after PUBACK: {retired_connected:?})"
    );
    subscriber.disconnect();
    let (mut subscriber, present) = Client::connect(broker.addr, level, "started-qos1", false);
    assert!(present, "conformance-guard: session-resumed");
    publisher.publish(11, "barrier", b"marker", 1);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker",
        "conformance-assert: started-qos1-completes (the first PUBLISH after resuming is {read:?})"
    );
    subscriber.ack(0x40, read.packet_id.expect("a QoS 1 marker"));
    subscriber.ping();
    let work = store_until(&broker, "started-qos1", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        work,
        (vec![], 0),
        "the completed delivery left no claim or obligation"
    );
    // Control run: a second persistent subscriber that omits PUBACK after
    // UNSUBACK and disconnects must still receive a same-ID DUP replay on
    // resume (proving disconnect does not discard unmatched unacked claims).
    let (mut unacked, _) = Client::connect(broker.addr, level, "started-qos1-unacked", false);
    unacked.subscribe(1, "old/+", 1);
    unacked.subscribe(2, "barrier", 1);
    let unacked_id = start_then_unsubscribe(&mut unacked, &mut publisher, 1);
    unacked.disconnect();
    let (mut resumed_unacked, present) =
        Client::connect(broker.addr, level, "started-qos1-unacked", false);
    assert!(present, "conformance-guard: control-session-resumed");
    publisher.publish(12, "barrier", b"ctrl-marker", 1);
    let (first, body) = resumed_unacked.read();
    let replayed = resumed_unacked.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30
            && first & 0x08 == 0x08
            && (first >> 1) & 3 == 1
            && replayed.topic == "old/a"
            && replayed.payload == b"started"
            && replayed.packet_id == Some(unacked_id),
        "conformance-assert: started-qos1-completes (without PUBACK, expected same-ID DUP replay of old/a({unacked_id}), got {first:#04x} {replayed:?})"
    );
    resumed_unacked.ack(0x40, unacked_id);
    let (m_first, m_body) = resumed_unacked.read();
    let marker = resumed_unacked.decode_publish(m_first, &m_body);
    assert!(
        m_first & 0xf0 == 0x30 && marker.topic == "barrier" && marker.payload == b"ctrl-marker",
        "conformance-guard: control-marker ({m_first:#04x} {marker:?})"
    );
    resumed_unacked.ack(0x40, marker.packet_id.expect("a QoS 1 marker"));
    resumed_unacked.ping();
    let ctrl_work = store_until(&broker, "started-qos1-unacked", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        ctrl_work,
        (vec![], 0),
        "conformance-assert: started-qos1-completes (control delivery left durable work: {ctrl_work:?})"
    );
}

fn a_publication_after_the_unsuback_is_not_delivered(level: u8) {
    let broker = Broker::start(&format!("late-{level}"));
    let (mut subscriber, mut publisher) = subscribed(&broker, level, "late", 1);
    subscriber.unsubscribe(0x1234, &["old/+"]);
    let (first, unsuback) = subscriber.read();
    assert!(
        first == 0xb0 && unsuback[..2] == [0x12, 0x34],
        "conformance-guard: unsuback ({first:#04x} {unsuback:02x?})"
    );
    // Two distinct matching publications accepted by the broker after the
    // UNSUBACK, then a marker on the filter the subscriber kept: the marker is
    // the first PUBLISH it reads.
    publisher.publish(10, "old/", b"late-1", 1);
    publisher.publish(11, "old/a", b"late-2", 1);
    publisher.publish(12, "barrier", b"marker", 1);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker",
        "conformance-assert: no-delivery-after-unsuback (the first PUBLISH read is {read:?})"
    );
    subscriber.ack(0x40, read.packet_id.expect("a QoS 1 marker"));
    subscriber.ping();
    // No obligation for `old/` or `old/a` was queued behind the marker for later replay.
    let work = store_until(&broker, "late", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        work,
        (vec![], 0),
        "conformance-assert: no-delivery-after-unsuback (durable claims/obligations left after marker: {work:?})"
    );
    // Reconnect with Clean Start / Clean Session 0 and require a fresh marker
    // to be the first PUBLISH on the resumed session too.
    subscriber.disconnect();
    let (mut resumed, present) = Client::connect(broker.addr, level, "late", false);
    assert!(present, "conformance-guard: session-resumed");
    publisher.publish(13, "barrier", b"marker-2", 1);
    let (first, body) = resumed.read();
    let read = resumed.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && read.topic == "barrier" && read.payload == b"marker-2",
        "conformance-assert: no-delivery-after-unsuback (on resume, first PUBLISH is {read:?})"
    );
    resumed.ack(0x40, read.packet_id.expect("a QoS 1 marker"));
    resumed.ping();
    let after_resume = store_until(&broker, "late", |claims, obligations| {
        claims.is_empty() && obligations == 0
    });
    assert_eq!(
        after_resume,
        (vec![], 0),
        "conformance-assert: no-delivery-after-unsuback (durable claims/obligations after resume: {after_resume:?})"
    );
}

fn an_unsubscribe_that_removes_nothing_is_answered(level: u8, assertion: &str) {
    let broker = Broker::start(&format!("absent-{level}"));
    let (mut subscriber, _) = Client::connect(broker.addr, level, "absent", false);
    subscriber.subscribe(1, "kept", 1);
    // Two filters the session has no subscription for, a PINGREQ, then a
    // second UNSUBSCRIBE, of the filter the session holds. Neither
    // specification orders a PINGRESP against an UNSUBACK, and the broker
    // may answer a PINGREQ before an UNSUBSCRIBE that waits for the store:
    // a PINGRESP is read wherever it comes. The UNSUBSCRIBEs of one
    // connection are answered in their order, so the UNSUBACK of the
    // second is the fence: the first UNSUBACK read answers the first
    // UNSUBSCRIBE, or it never came.
    subscriber.unsubscribe(0x1235, &["missing", "absent"]);
    subscriber.send(&[0xc0, 0]);
    subscriber.unsubscribe(0x2468, &["kept"]);
    let mut pingresps = 0;
    let mut next = |subscriber: &mut Client| loop {
        let (first, body) = subscriber.read();
        if first == 0xd0 && body.is_empty() && pingresps == 0 {
            pingresps += 1;
            continue;
        }
        break (first, body);
    };
    let (first, body) = next(&mut subscriber);
    if assertion == "unsuback-answers" {
        assert!(
            first == 0xb0 && body.len() >= 2 && body[..2] != [0x24, 0x68],
            "conformance-assert: unsuback-answers (got {first:#04x} {body:02x?} before any UNSUBACK of UNSUBSCRIBE 0x1235)"
        );
    } else {
        assert!(
            first == 0xb0 && body.len() >= 2,
            "conformance-guard: unsuback (got {first:#04x} {body:02x?})"
        );
        assert_eq!(
            body[..2],
            [0x12, 0x35],
            "conformance-assert: unsuback-same-identifier (UNSUBACK {body:02x?} to UNSUBSCRIBE 0x1235)"
        );
    }
    let expected: &[u8] = if level == V5 {
        &[0x12, 0x35, 0, 0x11, 0x11]
    } else {
        &[0x12, 0x35]
    };
    assert_eq!(body, expected, "the whole UNSUBACK");
    let (first, fence) = next(&mut subscriber);
    let expected: &[u8] = if level == V5 {
        &[0x24, 0x68, 0, 0x00]
    } else {
        &[0x24, 0x68]
    };
    assert_eq!(
        (first, fence.as_slice()),
        (0xb0, expected),
        "the UNSUBACK of the second UNSUBSCRIBE"
    );
    if pingresps == 0 {
        let (first, body) = subscriber.read();
        assert_eq!((first, body.len()), (0xd0, 0), "the PINGRESP");
    }
}

#[test]
fn an_unsubscribe_lets_a_started_qos2_delivery_reach_pubrel_v5() {
    unsubscribe_lets_a_started_qos2_delivery_reach_pubrel(V5);
}

#[test]
fn an_unsubscribe_lets_a_started_qos2_delivery_reach_pubrel_v311() {
    unsubscribe_lets_a_started_qos2_delivery_reach_pubrel(V311);
}

#[test]
fn an_unsubscribe_lets_a_started_qos1_delivery_finish_with_its_puback_v5() {
    unsubscribe_lets_a_started_qos1_delivery_finish_with_its_puback(V5);
}

#[test]
fn an_unsubscribe_lets_a_started_qos1_delivery_finish_with_its_puback_v311() {
    unsubscribe_lets_a_started_qos1_delivery_finish_with_its_puback(V311);
}

#[test]
fn a_publication_after_the_unsuback_is_not_delivered_through_the_removed_filter_v5() {
    a_publication_after_the_unsuback_is_not_delivered(V5);
}

#[test]
fn a_publication_after_the_unsuback_is_not_delivered_through_the_removed_filter_v311() {
    a_publication_after_the_unsuback_is_not_delivered(V311);
}

#[test]
fn an_unsubscribe_that_removes_nothing_is_still_answered_v5() {
    an_unsubscribe_that_removes_nothing_is_answered(V5, "unsuback-answers");
}

#[test]
fn an_unsubscribe_that_removes_nothing_is_still_answered_v311() {
    an_unsubscribe_that_removes_nothing_is_answered(V311, "unsuback-answers");
}

#[test]
fn an_unsuback_carries_the_identifier_of_its_unsubscribe_v5() {
    an_unsubscribe_that_removes_nothing_is_answered(V5, "unsuback-same-identifier");
}

#[test]
fn an_unsuback_carries_the_identifier_of_its_unsubscribe_v311() {
    an_unsubscribe_that_removes_nothing_is_answered(V311, "unsuback-same-identifier");
}

#[test]
fn an_mqtt5_unsuback_answers_each_filter_with_an_unsubscribe_reason_code() {
    let broker = Broker::start("reason-codes");
    let (mut subscriber, _) = Client::connect(broker.addr, V5, "reasons", false);
    subscriber.subscribe(1, "old/+", 1);
    subscriber.unsubscribe(0x1234, &["old/+", "missing"]);
    let (first, body) = subscriber.read();
    assert!(
        first == 0xb0 && body[..2] == [0x12, 0x34] && body.get(2) == Some(&0),
        "conformance-guard: unsuback ({first:#04x} {body:02x?})"
    );
    let codes = &body[3..];
    assert_eq!(codes.len(), 2, "conformance-guard: one code per filter");
    assert!(
        codes
            .iter()
            .all(|code| matches!(code, 0 | 0x11 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91)),
        "conformance-assert: unsubscribe-reason-codes ({codes:02x?})"
    );
    assert_eq!(codes, [0, 0x11], "removed, then no subscription existed");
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
