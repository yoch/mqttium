//! A Will is published at the QoS its client asked for (0, 1 or 2), on a
//! connection lost without DISCONNECT, and a QoS 2 Will queued for an
//! offline subscriber survives a restart of the broker between the loss and
//! the delivery. Mosquitto 2.1.4 publishes the Will at the QoS asked.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-will-qos-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        Self(dir)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Broker {
    child: Child,
    addr: SocketAddr,
}

impl Broker {
    /// A broker on the SQLite store of `dir` (created or reopened).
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
        Self { child, addr }
    }

    /// Ends the process at once, as a crash does.
    fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The broker under test. `MQTTIUMD_TEST_BROKER_ARGS` (whitespace-separated)
/// is put first on its command line, so that the same suite runs in another
/// configuration.
fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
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

/// A CONNECT at `level` of `client_id`. `keep` keeps the session (3.1.1
/// CleanSession 0; level 5 Clean Start 0 and Session Expiry 3600 s); a
/// Will of "gone" on `will/a` at `will_qos` when given.
fn connect(level: u8, client_id: &[u8], keep: bool, will_qos: Option<u8>) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(level);
    let mut flags = if keep { 0 } else { 0x02 };
    if let Some(qos) = will_qos {
        flags |= 0x04 | (qos << 3);
    }
    body.push(flags);
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == V5 {
        if keep {
            body.extend_from_slice(&[5, 0x11, 0, 0, 0x0e, 0x10]);
        } else {
            body.push(0);
        }
    }
    bytes_field(client_id, &mut body);
    if will_qos.is_some() {
        if level == V5 {
            body.push(0);
        }
        bytes_field(b"will/a", &mut body);
        bytes_field(b"gone", &mut body);
    }
    packet(0x10, &body)
}

#[derive(Debug, PartialEq, Eq)]
enum Read1 {
    Packet(u8, Vec<u8>),
    Closed,
}

struct Client {
    stream: TcpStream,
}

impl Client {
    fn open(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Self { stream }
    }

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
            Err(e) => panic!("no packet and no close in 5 s: {e}"),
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

    /// Connects; returns the CONNACK's Session Present flag.
    fn connected(addr: SocketAddr, connect: &[u8]) -> (Self, bool) {
        let mut client = Self::open(addr);
        client.send(connect);
        match client.read() {
            Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0 => (client, body[0] == 1),
            other => panic!("not connected: {other:02x?}"),
        }
    }
}

fn subscribe(client: &mut Client, level: u8, filter: &[u8], qos: u8) {
    let mut body = 1u16.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    bytes_field(filter, &mut body);
    body.push(qos);
    client.send(&packet(0x82, &body));
    let mut expected = 1u16.to_be_bytes().to_vec();
    if level == V5 {
        expected.push(0);
    }
    expected.push(qos);
    assert_eq!(client.read(), Read1::Packet(0x90, expected), "subscribed");
}

/// The next PUBLISH: its QoS, topic and payload, its QoS 1 or 2 exchange
/// completed by the subscriber.
fn delivered(client: &mut Client, level: u8) -> (u8, Vec<u8>, Vec<u8>) {
    let (first, body) = match client.read() {
        Read1::Packet(first, body) if first >> 4 == 3 => (first, body),
        other => panic!("a PUBLISH was expected: {other:02x?}"),
    };
    let qos = (first >> 1) & 3;
    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic = body[2..2 + topic_length].to_vec();
    let mut at = 2 + topic_length;
    let packet_id = (qos > 0).then(|| {
        let id = [body[at], body[at + 1]];
        at += 2;
        id
    });
    if level == V5 {
        let (mut length, mut shift, mut used) = (0usize, 0, 0);
        loop {
            let byte = body[at + used];
            length |= usize::from(byte & 0x7f) << shift;
            used += 1;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
        at += used + length;
    }
    let payload = body[at..].to_vec();
    match (qos, packet_id) {
        (1, Some(id)) => client.send(&packet(0x40, &id)),
        (2, Some(id)) => {
            client.send(&packet(0x50, &id));
            assert!(
                matches!(client.read(), Read1::Packet(0x62, ack) if ack[..2] == id),
                "a PUBREL was expected"
            );
            client.send(&packet(0x70, &id));
        }
        _ => {}
    }
    (qos, topic, payload)
}

/// The Will of a connection lost without DISCONNECT reaches a subscriber at
/// QoS 2 at the Will's own QoS, for each QoS and each protocol level.
fn will_at_its_qos(level: u8) {
    let dir = Directory::new();
    let broker = Broker::start(&dir.0);
    let (mut subscriber, _) =
        Client::connected(broker.addr, &connect(level, b"watcher", false, None));
    subscribe(&mut subscriber, level, b"will/#", 2);
    for qos in [0u8, 1, 2] {
        let client = format!("will-{qos}");
        let (will, _) = Client::connected(
            broker.addr,
            &connect(level, client.as_bytes(), false, Some(qos)),
        );
        drop(will);
        let (delivered_qos, topic, payload) = delivered(&mut subscriber, level);
        assert_eq!(
            (delivered_qos, topic.as_slice(), payload.as_slice()),
            (qos, &b"will/a"[..], &b"gone"[..]),
            "level {level}: the Will asked at QoS {qos}"
        );
    }
}

#[test]
fn a_will_is_published_at_its_qos() {
    will_at_its_qos(V5);
}

#[test]
fn a_legacy_will_is_published_at_its_qos() {
    will_at_its_qos(V311);
}

/// The durable obligations of the store at `dir`, read until there are
/// `want` of them or 5 s have passed: the last count.
fn queued(dir: &Path, want: usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let count = mqttiumd_store_sqlite::SqliteStore::inspect(&dir.join("store.sqlite"))
            .map_or(usize::MAX, |state| state.obligations.len());
        if count == want || Instant::now() >= deadline {
            return count;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A QoS 2 Will queued for an offline subscriber, the broker ended at once,
/// started again on the same store: the subscriber's resumed session gets
/// the Will at QoS 2.
fn qos2_will_across_a_restart(level: u8) {
    let dir = Directory::new();
    let broker = Broker::start(&dir.0);
    let (mut subscriber, _) =
        Client::connected(broker.addr, &connect(level, b"offline-watcher", true, None));
    subscribe(&mut subscriber, level, b"will/#", 2);
    subscriber.send(&packet(0xe0, &[]));
    drop(subscriber);
    let (will, _) = Client::connected(broker.addr, &connect(level, b"will-2", false, Some(2)));
    drop(will);
    assert_eq!(
        queued(&dir.0, 1),
        1,
        "the Will is queued for the subscriber"
    );
    broker.kill();
    let broker = Broker::start(&dir.0);
    let (mut subscriber, present) =
        Client::connected(broker.addr, &connect(level, b"offline-watcher", true, None));
    assert!(present, "the subscriber's session was kept");
    assert_eq!(
        delivered(&mut subscriber, level),
        (2, b"will/a".to_vec(), b"gone".to_vec())
    );
    drop(broker);
}

#[test]
fn a_qos2_will_survives_a_restart_before_its_delivery() {
    qos2_will_across_a_restart(V5);
}

#[test]
fn a_legacy_qos2_will_survives_a_restart_before_its_delivery() {
    qos2_will_across_a_restart(V311);
}
