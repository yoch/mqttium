//! The broker's send quota read on the wire, at MQTT 5.0 (MQTT-3.3.4-10,
//! MQTT-4.9.0-3): a subscriber that announced Receive Maximum 1 holds one
//! QoS 2 PUBLISH unacknowledged, so the broker's quota toward it is zero;
//! the packets other than PUBLISH still flow.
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
    /// CONNECT, at `level`; unless `clean`, a persistent session (Clean
    /// Start 0, Session Expiry Interval 300 s) announcing Receive Maximum 1. Returns the client and the Session Present flag.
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
                // Session Expiry Interval 300 s, Receive Maximum 1.
                body.extend_from_slice(&[8, 0x11, 0, 0, 0x01, 0x2c, 0x21, 0, 1]);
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

    /// Passively reads one packet within `limit` with no outbound or inbound
    /// trigger traffic. Returns `None` if nothing arrives before `limit`.
    fn read_within(&mut self, limit: Duration) -> Option<(u8, Vec<u8>)> {
        let deadline = Instant::now() + limit;
        let result = (|| {
            let mut read_exact_bounded = |buf: &mut [u8]| -> Option<()> {
                let left = deadline.checked_duration_since(Instant::now())?;
                self.stream.set_read_timeout(Some(left)).unwrap();
                match self.stream.read_exact(buf) {
                    Ok(()) => Some(()),
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        None
                    }
                    Err(e) => panic!("conformance-guard: passive-read ({e})"),
                }
            };
            let mut first = [0u8; 1];
            read_exact_bounded(&mut first)?;
            let mut length = Vec::new();
            loop {
                let mut byte = [0u8; 1];
                read_exact_bounded(&mut byte)?;
                length.push(byte[0]);
                if byte[0] & 0x80 == 0 {
                    break;
                }
            }
            let mut body = vec![0u8; read_varint(&length).0];
            if !body.is_empty() {
                read_exact_bounded(&mut body)?;
            }
            Some((first[0], body))
        })();
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        result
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

/// A persistent subscriber with Receive Maximum 1 holding the first send
/// of a QoS 2 PUBLISH on `win/a` unacknowledged, and a second publication,
/// QoS 1 on `win/b`, accepted by the broker and waiting for that window.
fn full_window(broker: &Broker, name: &str) -> (Client, Client, u16) {
    let (mut subscriber, _) = Client::connect(broker.addr, V5, name, false);
    subscriber.subscribe(1, "win/+", 2);
    let (mut publisher, _) = Client::connect(broker.addr, V5, &format!("{name}-pub"), true);
    publisher.publish(10, "win/a", b"first", 2);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && (first >> 1) & 3 == 2 && read.topic == "win/a",
        "conformance-guard: window-full (the QoS 2 PUBLISH on win/a, got {first:#04x} {read:?})"
    );
    let packet_id = read.packet_id.expect("conformance-guard: window-full");
    publisher.publish(11, "win/b", b"second", 1);
    // In the store: two obligations, the second waiting for the window (it
    // may already hold a claimed identifier; the wire shows it unsent).
    let (claims, obligations) = store_until(broker, name, |claims, obligations| {
        claims.contains(&packet_id) && obligations == 2
    });
    assert!(
        claims.contains(&packet_id) && obligations == 2,
        "conformance-guard: second-delivery-waiting (claims {claims:?}, obligations {obligations})"
    );
    (subscriber, publisher, packet_id)
}

#[test]
fn a_pubrel_is_not_delayed_by_a_full_publish_window() {
    let broker = Broker::start("zero-quota-pubrel");
    let (mut subscriber, mut publisher, packet_id) = full_window(&broker, "quota-pubrel");
    // Window still full (the PUBREL keeps the reservation until PUBCOMP):
    // send PUBREC and then keep BOTH subscriber and publisher completely idle;
    // require same-ID PUBREL on a bounded passive read before any marker.
    subscriber.ack(0x50, packet_id);
    let got = subscriber.read_within(Duration::from_secs(1));
    assert!(
        matches!(
            &got,
            Some((0x62, body))
                if body.len() >= 2
                    && body[..2] == packet_id.to_be_bytes()
                    && (body.len() == 2 || body[2] == 0)
        ),
        "conformance-assert: pubrel-at-zero-quota (expected passive PUBREL({packet_id}) with no subscriber or publisher traffic and win/b blocked, got {got:02x?})"
    );
    // One QoS 0 marker after observing PUBREL confirms win/b stays blocked
    // while the QoS 2 slot is still occupied by PUBREL.
    let (leaked, extra) =
        answered_before_markers(&mut subscriber, &mut publisher, 1, |first, _| {
            first & 0xf0 == 0x30
        });
    assert!(
        !leaked && extra.is_empty(),
        "conformance-assert: pubrel-at-zero-quota (second PUBLISH leaked before PUBCOMP: {extra:02x?})"
    );
    // PUBCOMP frees the window: the waiting QoS 1 PUBLISH comes next.
    subscriber.ack(0x70, packet_id);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && read.topic == "win/b" && read.payload == b"second",
        "conformance-guard: waiting-publish-after-pubcomp (got {first:#04x} {read:?})"
    );
}

#[test]
fn a_full_publish_window_still_answers_every_other_control_packet() {
    let broker = Broker::start("zero-quota-controls");
    let (mut subscriber, _publisher, packet_id) = full_window(&broker, "quota-controls");
    // With the window full and a PUBLISH waiting, each request of the
    // subscriber is answered in turn; no PUBLISH comes in between.
    let expect = |client: &mut Client, bytes: &[u8], answer: u8, id: Option<u16>| {
        client.send(bytes);
        let (first, body) = client.read();
        assert!(
            first == answer && id.is_none_or(|id| body[..2] == id.to_be_bytes()),
            "expected {answer:#04x} {id:?} at zero quota, got {first:#04x} {body:02x?}"
        );
    };
    expect(&mut subscriber, &[0xc0, 0], 0xd0, None);
    let mut body = 7u16.to_be_bytes().to_vec();
    body.push(0);
    text("other", &mut body);
    body.push(1);
    expect(&mut subscriber, &packet(0x82, &body), 0x90, Some(7));
    let mut body = 8u16.to_be_bytes().to_vec();
    body.push(0);
    text("other", &mut body);
    expect(&mut subscriber, &packet(0xa2, &body), 0xb0, Some(8));
    let mut body = Vec::new();
    text("unrelated", &mut body);
    body.extend_from_slice(&9u16.to_be_bytes());
    body.push(0);
    body.extend_from_slice(b"q1");
    expect(&mut subscriber, &packet(0x32, &body), 0x40, Some(9));
    let mut body = Vec::new();
    text("unrelated", &mut body);
    body.extend_from_slice(&12u16.to_be_bytes());
    body.push(0);
    body.extend_from_slice(b"q2");
    expect(&mut subscriber, &packet(0x34, &body), 0x50, Some(12));
    expect(
        &mut subscriber,
        &packet(0x62, &12u16.to_be_bytes()),
        0x70,
        Some(12),
    );
    // Then the exchange completes and the waiting PUBLISH is sent.
    expect(
        &mut subscriber,
        &packet(0x50, &packet_id.to_be_bytes()),
        0x62,
        Some(packet_id),
    );
    subscriber.ack(0x70, packet_id);
    let (first, body) = subscriber.read();
    let read = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && read.topic == "win/b",
        "the waiting PUBLISH after PUBCOMP, got {first:#04x} {read:?}"
    );
}

/// Rounds, 50 ms apart, of a QoS 0 marker the publisher sends on `win/zero`
/// (a QoS 0 PUBLISH needs no send quota), each read on the subscriber up to
/// that marker: at most `rounds`, or until a packet read satisfies `wanted`.
/// Returns whether one did, and the packets other than the markers.
fn answered_before_markers(
    subscriber: &mut Client,
    publisher: &mut Client,
    rounds: usize,
    wanted: impl Fn(u8, &[u8]) -> bool,
) -> (bool, Vec<(u8, Vec<u8>)>) {
    let mut read = Vec::new();
    for round in 0..rounds {
        let marker = format!("z{round}");
        publisher.publish(0, "win/zero", marker.as_bytes(), 0);
        loop {
            let (first, body) = subscriber.read();
            if first == 0x30 && subscriber.decode_publish(first, &body).payload == marker.as_bytes()
            {
                break;
            }
            read.push((first, body));
        }
        if read.iter().any(|(first, body)| wanted(*first, body)) {
            return (true, read);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (false, read)
}

#[test]
fn a_full_publish_window_does_not_delay_a_suback() {
    let broker = Broker::start("zero-quota-suback");
    let (mut subscriber, mut publisher, packet_id) = full_window(&broker, "quota-suback");
    let mut body = 7u16.to_be_bytes().to_vec();
    body.push(0);
    text("other", &mut body);
    body.push(1);
    subscriber.send(&packet(0x82, &body));
    // Require SUBACK(7) on a bounded passive read with win/b still waiting and
    // zero marker traffic that might otherwise flush a stalled write buffer.
    let got = subscriber.read_within(Duration::from_secs(1));
    assert!(
        matches!(&got, Some((0x90, body)) if body.len() >= 2 && body[..2] == [0, 7]),
        "conformance-assert: suback-at-zero-quota (expected passive SUBACK(7) while win/a unacked and win/b waiting, got {got:02x?})"
    );
    let (leaked, extra) =
        answered_before_markers(&mut subscriber, &mut publisher, 1, |first, _| {
            first & 0xf0 == 0x30
        });
    assert!(
        !leaked && extra.is_empty(),
        "conformance-assert: suback-at-zero-quota (waiting PUBLISH leaked before win/a released: {extra:02x?})"
    );
    // Complete win/a and verify the waiting win/b delivery arrives only now.
    subscriber.ack(0x50, packet_id);
    let got_pubrel = subscriber.read_within(Duration::from_secs(1));
    assert!(
        matches!(&got_pubrel, Some((0x62, body)) if body.len() >= 2 && body[..2] == packet_id.to_be_bytes()),
        "conformance-guard: release-pubrel ({got_pubrel:02x?})"
    );
    subscriber.ack(0x70, packet_id);
    let (first, body) = subscriber.read();
    let waiting = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && waiting.topic == "win/b" && waiting.payload == b"second",
        "conformance-guard: waiting-publish-after-suback ({first:#04x} {waiting:?})"
    );
}

#[test]
fn a_full_publish_window_still_answers_an_inbound_publish() {
    let broker = Broker::start("zero-quota-puback");
    let (mut observer, _) = Client::connect(broker.addr, V5, "quota-observer", true);
    observer.subscribe(1, "unrelated", 1);
    let (mut subscriber, _publisher, packet_id) = full_window(&broker, "quota-puback");
    let mut body = Vec::new();
    text("unrelated", &mut body);
    body.extend_from_slice(&9u16.to_be_bytes());
    body.push(0);
    body.extend_from_slice(b"q1");
    subscriber.send(&packet(0x32, &body));
    // Passively read PUBACK(9) with zero marker traffic on the quiet full-window
    // connection.
    let got = subscriber.read_within(Duration::from_secs(1));
    assert!(
        matches!(
            &got,
            Some((0x40, body))
                if body.len() >= 2
                    && body[..2] == [0, 9]
                    && (body.len() == 2 || body[2] == 0x00)
        ),
        "conformance-assert: puback-at-zero-quota (expected passive successful PUBACK(9) with no marker traffic, got {got:02x?})"
    );
    // Before releasing `subscriber`'s send quota, verify the broker actually
    // processed and routed the inbound publication to `observer`.
    let (obs_first, obs_body) = observer.read();
    let forwarded = observer.decode_publish(obs_first, &obs_body);
    assert!(
        obs_first & 0xf0 == 0x30 && forwarded.topic == "unrelated" && forwarded.payload == b"q1",
        "conformance-assert: puback-at-zero-quota (observer did not receive original payload while quota was zero: {obs_first:#04x} {forwarded:?})"
    );
    observer.ack(0x40, forwarded.packet_id.expect("QoS 1 delivery"));
    // Still at zero quota (win/a unacknowledged, win/b waiting): send PINGREQ
    // and passively read PINGRESP without marker traffic.
    subscriber.send(&[0xc0, 0]);
    let pong = subscriber.read_within(Duration::from_secs(1));
    assert_eq!(
        pong,
        Some((0xd0, vec![])),
        "conformance-assert: puback-at-zero-quota (expected passive PINGRESP at zero quota with no marker traffic, got {pong:02x?})"
    );
    // Releasing win/a frees the window and delivers the waiting win/b.
    subscriber.ack(0x50, packet_id);
    let got_pubrel = subscriber.read_within(Duration::from_secs(1));
    assert!(
        matches!(&got_pubrel, Some((0x62, body)) if body.len() >= 2 && body[..2] == packet_id.to_be_bytes()),
        "conformance-guard: release-pubrel ({got_pubrel:02x?})"
    );
    subscriber.ack(0x70, packet_id);
    let (first, body) = subscriber.read();
    let waiting = subscriber.decode_publish(first, &body);
    assert!(
        first & 0xf0 == 0x30 && waiting.topic == "win/b" && waiting.payload == b"second",
        "conformance-guard: waiting-publish-after-puback ({first:#04x} {waiting:?})"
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
