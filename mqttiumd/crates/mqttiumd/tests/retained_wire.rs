//! Retained messages read on the wire (slice 4 of lot 13), at level 5 and
//! at level 4, on the durable store: Retain Handling 2, the removal by an
//! empty retained PUBLISH, the stored QoS, the RETAIN flag of a replay and
//! the replay that a repeated identical SUBSCRIBE causes.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. An absence is never inferred from a silent
//! read: a replay that must not come is checked against a later live
//! publication on the same topic, which follows any replay of the
//! subscription it was published after.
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

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
    dir: PathBuf,
    remove_on_drop: bool,
}

impl Broker {
    fn start() -> Self {
        Self::start_with(&[])
    }

    /// A broker with `extra` arguments after the usual ones.
    fn start_with(extra: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-retained-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        Self::start_at(dir, extra, true)
    }

    /// Starts a broker on an existing or fresh `dir`.
    fn start_at(dir: PathBuf, extra: &[&str], remove_on_drop: bool) -> Self {
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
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
        Self {
            child: Some(child),
            addr,
            dir,
            remove_on_drop,
        }
    }

    /// What this broker lets the stored messages take, as its journal says at
    /// the start: `name` is one of the shares of `stored_messages_limit`.
    fn share(&self, name: &str) -> usize {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let events = std::fs::read_to_string(self.dir.join("events.jsonl")).unwrap();
            let record = events
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find(|event| event["kind"] == "stored_messages_limit");
            if let Some(record) = record {
                return record["details"][name].as_str().unwrap().parse().unwrap();
            }
            assert!(Instant::now() < deadline, "no stored_messages_limit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Cleanly stops the broker with SIGINT, keeping `dir` intact for restart.
    fn stop(mut self) -> PathBuf {
        let mut child = self.child.take().expect("a running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "conformance-guard: clean-stop ({status})");
                break;
            }
            assert!(Instant::now() < deadline, "conformance-guard: clean-stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        self.remove_on_drop = false;
        self.dir.clone()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if self.remove_on_drop {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RetainedRow {
    Absent,
    Present(Vec<u8>),
    StoreRefused(String),
}

/// Inspects the running (or stopped) broker's durable store and returns
/// whether `topic` currently has a retained row (and, if so, its payload).
fn retained_row(dir: &Path, topic: &[u8]) -> RetainedRow {
    let state = match mqttiumd_store_volatile::LogStore::inspect(&dir.join("store.sqlite")) {
        Ok(state) => state,
        Err(error) => return RetainedRow::StoreRefused(format!("{error:?}")),
    };
    let Some(record) = state.retained.get(topic) else {
        return RetainedRow::Absent;
    };
    let Some(publication) = state.publications.get(&record.publication) else {
        return RetainedRow::StoreRefused("missing retained publication".to_owned());
    };
    let bytes = state
        .payloads
        .get(&publication.payload)
        .map(|p| p.bytes.as_slice().to_vec())
        .unwrap_or_default();
    RetainedRow::Present(bytes)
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

/// A connection of `client_id` at `level` whose session outlives it (Clean
/// Start 0 and, at level 5, a Session Expiry Interval of 300 s), and
/// whether its CONNACK has Session Present 1.
fn persistent(broker: &Broker, level: u8, client_id: &[u8]) -> (Client, bool) {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[level, 0x00, 0, 60]);
    if level == V5 {
        body.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
    }
    bytes_field(client_id, &mut body);
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &body));
    let read = client.read();
    assert!(
        is_success(&read),
        "conformance-guard: connected ({read:02x?})"
    );
    let present = matches!(&read, Read1::Packet(_, body) if body[0] & 1 == 1);
    (client, present)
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

/// Publishes and completes the publisher's side (QoS 1 or 2).
fn publish(
    client: &mut Client,
    level: u8,
    packet_id: u16,
    topic: &[u8],
    qos: u8,
    retain: bool,
    payload: &[u8],
) {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(payload);
    client.send(&packet(0x30 | (qos << 1) | u8::from(retain), &body));
    let id = packet_id.to_be_bytes();
    match (qos, client.read()) {
        (1, Read1::Packet(0x40, ack)) if ack[..2] == id => {}
        (2, Read1::Packet(0x50, ack)) if ack[..2] == id => {
            client.send(&packet(0x62, &id));
            assert!(
                matches!(client.read(), Read1::Packet(0x70, ack) if ack[..2] == id),
                "conformance-guard: publisher-pubcomp"
            );
        }
        (_, other) => panic!("conformance-guard: publisher-ack ({other:02x?})"),
    }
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

/// Reads one PUBLISH with an independent decoder of its variable header
/// and properties, and leaves it unacknowledged.
fn unacknowledged(client: &mut Client, level: u8) -> Forwarded {
    let (first, body) = match client.read() {
        Read1::Packet(first, body) if first >> 4 == 3 => (first, body),
        other => panic!("conformance-guard: forwarded-publish ({other:02x?})"),
    };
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

/// Reads one PUBLISH and completes its QoS 1 or 2 exchange.
fn forwarded(client: &mut Client, level: u8) -> Forwarded {
    let read = unacknowledged(client, level);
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

/// The first PUBLISH a new subscriber of `topic` reads, when a live
/// non-retained "live" is published right after its SUBACK: a retained
/// replay, if one was sent, comes first.
fn first_after_subscribe(broker: &Broker, level: u8, topic: &[u8], options: u8) -> Forwarded {
    let mut subscriber = connected(broker, level, b"late-subscriber");
    subscribe(&mut subscriber, level, 1, topic, options, 1);
    let mut publisher = connected(broker, level, b"live-publisher");
    publish(&mut publisher, level, 40, topic, 1, false, b"live");
    forwarded(&mut subscriber, level)
}

/// Every PUBLISH a new subscriber of `topic` reads when a live
/// non-retained "live", then a non-retained "marker", are published right
/// after its SUBACK, up to the marker: a retained replay sent before or
/// after the live publication is among them.
fn drained_after_subscribe(
    broker: &Broker,
    level: u8,
    topic: &[u8],
    options: u8,
) -> Vec<Forwarded> {
    let mut subscriber = connected(broker, level, b"late-subscriber");
    subscribe(&mut subscriber, level, 1, topic, options, 1);
    let mut publisher = connected(broker, level, b"live-publisher");
    publish(&mut publisher, level, 40, topic, 1, false, b"live");
    publish(&mut publisher, level, 41, topic, 1, false, b"marker");
    let mut reads = Vec::new();
    while reads.len() < 6 {
        let read = forwarded(&mut subscriber, level);
        let last = read.payload == b"marker";
        reads.push(read);
        if last {
            break;
        }
    }
    reads
}

fn payloads(reads: &[Forwarded]) -> Vec<Vec<u8>> {
    reads.iter().map(|read| read.payload.clone()).collect()
}

#[test]
fn retain_handling_2_sends_no_retained_message() {
    let broker = Broker::start();
    let mut publisher = connected(&broker, V5, b"rh-publisher");
    publish(&mut publisher, V5, 1, b"r/h", 1, true, b"kept");
    // Control: Retain Handling 0 replays it.
    let mut control = connected(&broker, V5, b"rh-control");
    subscribe(&mut control, V5, 1, b"r/h", 0x01, 1);
    let read = forwarded(&mut control, V5);
    assert!(
        read.payload == b"kept" && read.first & 1 == 1,
        "conformance-guard: retained-stored ({read:02x?})"
    );
    // Every delivery up to a marker published after the live one: the
    // retained message may come neither before nor after it.
    let reads = drained_after_subscribe(&broker, V5, b"r/h", 0x21);
    assert!(
        payloads(&reads) == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: rh2-no-retained ({reads:02x?})"
    );
}

/// A subscriber of `r/c` already present, then "old" retained (shown
/// stored: a control subscriber gets it replayed with RETAIN 1) and an
/// empty retained publication: what the first subscriber reads (the two
/// payloads, the empty one processed as a normal publication), and every
/// delivery of a later subscriber up to a marker.
fn cleared(level: u8) -> (Vec<Vec<u8>>, Vec<Forwarded>) {
    let broker = Broker::start();
    let mut existing = connected(&broker, level, b"clear-existing");
    subscribe(&mut existing, level, 1, b"r/c", 0x01, 1);
    let mut publisher = connected(&broker, level, b"clear-publisher");
    publish(&mut publisher, level, 1, b"r/c", 1, true, b"old");
    let mut control = connected(&broker, level, b"clear-control");
    subscribe(&mut control, level, 1, b"r/c", 0x01, 1);
    let stored = forwarded(&mut control, level);
    assert!(
        stored.payload == b"old" && stored.first & 1 == 1,
        "conformance-guard: retained-stored ({stored:02x?})"
    );
    publish(&mut publisher, level, 2, b"r/c", 1, true, b"");
    let live = vec![
        forwarded(&mut existing, level).payload,
        forwarded(&mut existing, level).payload,
    ];
    (live, drained_after_subscribe(&broker, level, b"r/c", 0x01))
}

#[test]
fn an_empty_retained_publish_removes_the_retained_message() {
    let broker = Broker::start();
    let mut existing = connected(&broker, V5, b"clear-existing");
    subscribe(&mut existing, V5, 1, b"r/c", 0x01, 1);
    let mut publisher = connected(&broker, V5, b"clear-publisher");
    publish(&mut publisher, V5, 1, b"r/c", 1, true, b"old");
    let mut control = connected(&broker, V5, b"clear-control");
    subscribe(&mut control, V5, 1, b"r/c", 0x01, 1);
    let stored = forwarded(&mut control, V5);
    assert!(
        stored.payload == b"old"
            && stored.first & 1 == 1
            && retained_row(&broker.dir, b"r/c") == RetainedRow::Present(b"old".to_vec()),
        "conformance-guard: retained-stored ({stored:02x?})"
    );
    publish(&mut publisher, V5, 2, b"r/c", 1, true, b"");
    let live = vec![
        forwarded(&mut existing, V5).payload,
        forwarded(&mut existing, V5).payload,
    ];
    let after_clear = retained_row(&broker.dir, b"r/c");
    let reads = drained_after_subscribe(&broker, V5, b"r/c", 0x01);
    // Drop clients, restart the broker on the same durable store, and verify a
    // fresh subscriber still observes no retained message after recovery.
    drop(existing);
    drop(control);
    drop(publisher);
    let dir = broker.stop();
    let restarted = Broker::start_at(dir, &[], true);
    let after_restart = retained_row(&restarted.dir, b"r/c");
    let reads_after_restart = drained_after_subscribe(&restarted, V5, b"r/c", 0x01);
    assert!(
        live == [b"old".to_vec(), Vec::new()]
            && after_clear == RetainedRow::Absent
            && payloads(&reads) == [b"live".to_vec(), b"marker".to_vec()]
            && after_restart == RetainedRow::Absent
            && payloads(&reads_after_restart) == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: cleared-no-retained (existing {live:02x?}; store after clear {after_clear:?}, wire {reads:02x?}; store after restart {after_restart:?}, wire {reads_after_restart:02x?})"
    );
}

#[test]
fn a_legacy_empty_retained_publish_removes_the_retained_message() {
    let (live, reads) = cleared(V311);
    assert!(
        live == [b"old".to_vec(), Vec::new()]
            && payloads(&reads) == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: legacy-cleared-no-retained (existing subscriber {live:02x?}; later one {reads:02x?})"
    );
}

/// On `r/p` a subscriber reads what each of the two PUBLISH left. On `r/q`
/// nobody subscribes before the second, so that no reading can have taken the
/// first away.
#[test]
fn a_retained_publish_replaces_the_retained_message() {
    for qos in [0u8, 1, 2] {
        let broker = Broker::start();
        let mut publisher = connected(&broker, V5, b"replace-publisher");
        let mut retain = |topic: &[u8], packet_id: u16, payload: &[u8]| {
            if qos == 0 {
                let mut body = Vec::new();
                bytes_field(topic, &mut body);
                body.push(0);
                body.extend_from_slice(payload);
                publisher.send(&packet(0x31, &body));
                // Its PUBACK comes once the PUBLISH before it was served.
                publish(&mut publisher, V5, 10, b"r/other", 1, false, b"after");
            } else {
                publish(&mut publisher, V5, packet_id, topic, qos, true, payload);
            }
        };
        // What a new subscriber reads, up to a marker sent after its SUBACK:
        // (RETAIN, topic, payload).
        let read = |topic: &[u8]| -> Vec<_> {
            drained_after_subscribe(&broker, V5, topic, 0x01)
                .into_iter()
                .map(|read| (read.first & 1, read.topic, read.payload))
                .collect()
        };
        let with = |topic: &[u8], retained: &[u8]| {
            [(1, retained), (0, &b"live"[..]), (0, b"marker")]
                .map(|(flag, payload)| (flag, topic.to_vec(), payload.to_vec()))
                .to_vec()
        };
        retain(b"r/p", 1, b"first");
        let stored = read(b"r/p");
        retain(b"r/p", 2, b"second");
        let replaced = read(b"r/p");
        retain(b"r/q", 3, b"first");
        retain(b"r/q", 4, b"second");
        let unread = read(b"r/q");
        assert!(
            stored == with(b"r/p", b"first"),
            "conformance-assert: retained-publish-stored (QoS {qos}: {stored:02x?})"
        );
        assert!(
            replaced == with(b"r/p", b"second") && unread == with(b"r/q", b"second"),
            "conformance-assert: retained-publish-replaced (QoS {qos}: {replaced:02x?}; without a reading between the two {unread:02x?})"
        );
    }
}

#[test]
fn a_legacy_retained_message_keeps_its_qos_2() {
    // The stored QoS is the publication's: QoS 2 kept under a QoS 2
    // subscription, and QoS 1 kept (not raised to the grant) under a QoS 2
    // subscription, so a broker that stores no QoS and replays at the
    // granted one fails.
    for stored in [2u8, 1] {
        let broker = Broker::start();
        let mut publisher = connected(&broker, V311, b"q2-publisher");
        publish(&mut publisher, V311, 1, b"r/q", stored, true, b"exactly");
        let mut subscriber = connected(&broker, V311, b"q2-subscriber");
        subscribe(&mut subscriber, V311, 1, b"r/q", 2, 2);
        let read = forwarded(&mut subscriber, V311);
        assert!(
            read.payload == b"exactly" && read.first & 1 == 1,
            "conformance-guard: retained-replay ({read:02x?})"
        );
        assert_eq!(
            (read.first >> 1) & 3,
            stored,
            "conformance-assert: retained-qos-kept (stored QoS {stored}: {read:02x?})"
        );
    }
}

#[test]
fn a_legacy_retained_replay_sets_retain_1() {
    let broker = Broker::start();
    let mut publisher = connected(&broker, V311, b"rf-publisher");
    publish(&mut publisher, V311, 1, b"r/f", 1, true, b"kept");
    let mut subscriber = connected(&broker, V311, b"rf-subscriber");
    subscribe(&mut subscriber, V311, 1, b"r/f", 1, 1);
    let read = forwarded(&mut subscriber, V311);
    assert_eq!(read.payload, b"kept", "conformance-guard: retained-replay");
    assert_eq!(
        read.first, 0x33,
        "conformance-assert: legacy-replay-retain-1 ({read:02x?})"
    );
}

/// A retained message on `r/s`, a subscription of `r/s` at QoS 1 (its
/// replay read), then the same filter again at QoS 0 with Retain Handling
/// 0 and a live publication sent once its SUBACK is read: the PUBLISHes
/// read up to the fence on `r/f9`, as (first byte, payload).
#[cfg(feature = "test-hooks")]
fn identical_subscribe_replays(level: u8) -> Vec<(u8, Vec<u8>)> {
    identical_subscribe_replays_with(level, 1, 0)
}

/// As `identical_subscribe_replays`, the two subscriptions of `r/s` with
/// the options bytes `first` (QoS 1) and `again` (QoS 0).
fn identical_subscribe_replays_with(level: u8, first: u8, again: u8) -> Vec<(u8, Vec<u8>)> {
    let broker = Broker::start();
    let mut publisher = connected(&broker, level, b"rs-publisher");
    publish(&mut publisher, level, 1, b"r/s", 1, true, b"kept");
    let mut subscriber = connected(&broker, level, b"rs-subscriber");
    // At the QoS of what it ends: no order holds between two QoS.
    subscribe(&mut subscriber, level, 1, b"r/f9", 0, 0);
    subscribe(&mut subscriber, level, 2, b"r/s", first, 1);
    let read = forwarded(&mut subscriber, level);
    assert!(
        read.payload == b"kept" && read.first == 0x33,
        "conformance-guard: first-replay ({read:02x?})"
    );
    // The same filter again, at QoS 0: replaced, and the replay re-sent.
    // The live publication is sent once the SUBACK is read, so that it is
    // routed after the replacement.
    subscriber.send(&subscribe_request(level, 3, b"r/s", again));
    let mut seen = Vec::new();
    let mut publish_after_suback = Some(&mut publisher);
    loop {
        match subscriber.read() {
            Read1::Packet(0x90, body) => {
                let expected: &[u8] = if level == V5 {
                    &[0, 3, 0, 0]
                } else {
                    &[0, 3, 0]
                };
                assert_eq!(body, expected, "conformance-guard: resubscribed-qos0");
                seen.push((0x90, b"SUBACK".to_vec()));
                let publisher = publish_after_suback.take().expect("one SUBACK");
                publish(publisher, level, 2, b"r/s", 1, false, b"live");
                publish(publisher, level, 3, b"r/f9", 1, false, b"fence");
            }
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let topic = body[2..2 + length].to_vec();
                let mut at = 2 + length + if first & 6 != 0 { 2 } else { 0 };
                if first & 6 != 0 {
                    subscriber.send(&packet(0x40, &body[2 + length..at]));
                }
                if level == V5 {
                    let (properties, used) = read_varint(&body[at..]);
                    at += used + properties;
                }
                if topic == b"r/f9" {
                    break;
                }
                seen.push((first, body[at..].to_vec()));
            }
            other => panic!("conformance-guard: resubscribe-packet ({other:02x?})"),
        }
        assert!(seen.len() <= 6, "conformance-guard: bounded ({seen:02x?})");
    }
    let publishes: Vec<_> = seen
        .iter()
        .filter(|(first, _)| *first != 0x90)
        .cloned()
        .collect();
    assert!(
        seen.iter().any(|(first, _)| *first == 0x90),
        "conformance-guard: resubscribe-acknowledged"
    );
    publishes
}

#[cfg(feature = "test-hooks")]
/// Facility (c), live traffic during a subscription replacement: a
/// publisher thread sends `STREAM` numbered QoS 1 publications on `r/n`
/// back to back (each acknowledged) while the subscriber, holding `r/n` at
/// QoS 1, sends the identical SUBSCRIBE once the 20th is acknowledged,
/// then a fence on `r/f9`. Returns the numbers the subscriber read, in
/// order, up to the fence, and whether the replacement was answered by its
/// SUBACK among them. The session of the subscriber is `kept` or not: its
/// messages come from the store, or from memory.
fn stream_during_replacement(level: u8, kept: bool) -> (Vec<u16>, bool) {
    replacement_with_publications_held(level, kept)
}

/// How many store commands of `point` have reached their test barrier.
#[cfg(feature = "test-hooks")]
fn barrier_hits(broker: &Broker, point: &str) -> usize {
    let wanted = format!("\"point\":\"{point}\"");
    std::fs::read_to_string(broker.dir.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.contains("barrier_hit") && line.contains(&wanted))
        .count()
}

/// Facility (c), with the overlap established by construction: the
/// broker's test hook holds the replacement's store command at
/// `subscription.prepared`; numbered QoS 1 publications 1 to `HELD` are
/// written while it is held (so they enter during the replacement), the
/// replacement is released, then publications up to `STREAM` follow. The
/// numbers the subscriber read up to a fence, and whether the replacement
/// was answered.
#[cfg(feature = "test-hooks")]
fn replacement_with_publications_held(level: u8, kept: bool) -> (Vec<u16>, bool) {
    const HELD: u16 = 5;
    const STREAM: u16 = 40;
    const POINT: &str = "subscription.prepared";
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-replacement-control-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("control dir");
    let control = dir.to_str().unwrap().to_owned();
    let broker = Broker::start_with(&["--test-control", &control, "--test-pause", POINT]);
    let release = || std::fs::write(dir.join(format!("release-{POINT}")), b"go").expect("release");
    let mut subscriber = if kept {
        persistent(&broker, level, b"stream-subscriber").0
    } else {
        connected(&broker, level, b"stream-subscriber")
    };
    // The first two SUBSCRIBEs pass their barrier at once.
    release();
    subscribe(&mut subscriber, level, 1, b"r/n", 1, 1);
    release();
    subscribe(&mut subscriber, level, 2, b"r/f9", 1, 1);
    let mut publisher = connected(&broker, level, b"stream-publisher");
    let hits = barrier_hits(&broker, POINT);
    subscriber.send(&subscribe_request(level, 3, b"r/n", 1));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while barrier_hits(&broker, POINT) == hits {
        assert!(
            std::time::Instant::now() < deadline,
            "conformance-guard: replacement-held"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // Written while the replacement is held: they enter during it.
    for number in 1..=HELD {
        let mut body = Vec::new();
        bytes_field(b"r/n", &mut body);
        body.extend_from_slice(&number.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        body.extend_from_slice(&number.to_be_bytes());
        publisher.send(&packet(0x32, &body));
    }
    std::thread::sleep(Duration::from_millis(100));
    release();
    for number in 1..=HELD {
        let read = publisher.read();
        assert!(
            matches!(&read, Read1::Packet(0x40, ack) if ack[..2] == number.to_be_bytes()),
            "conformance-guard: held-publication-acknowledged ({number}: {read:02x?})"
        );
    }
    for number in HELD + 1..=STREAM {
        publish(
            &mut publisher,
            level,
            number,
            b"r/n",
            1,
            false,
            &number.to_be_bytes(),
        );
    }
    publish(
        &mut publisher,
        level,
        STREAM + 1,
        b"r/f9",
        1,
        false,
        b"fence",
    );
    let (mut numbers, mut answered) = (Vec::new(), false);
    loop {
        match subscriber.read() {
            Read1::Packet(0x90, body) if body[..2] == [0, 3] => answered = true,
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let topic = body[2..2 + length].to_vec();
                let mut at = 2 + length;
                if first & 6 != 0 {
                    subscriber.send(&packet(0x40, &body[at..at + 2]));
                    at += 2;
                }
                if level == V5 {
                    let (properties, used) = read_varint(&body[at..]);
                    at += used + properties;
                }
                if topic == b"r/f9" {
                    break;
                }
                numbers.push(u16::from_be_bytes([body[at], body[at + 1]]));
            }
            other => panic!("conformance-guard: stream-packet ({other:02x?})"),
        }
        assert!(
            numbers.len() <= 2 * usize::from(STREAM),
            "conformance-guard: bounded"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
    (numbers, answered)
}

#[cfg(feature = "test-hooks")]
/// Every number of the stream once, in order.
fn uninterrupted(numbers: &[u16]) -> bool {
    numbers.iter().copied().eq(1..=40)
}

// Holds the replacement at a test barrier: built with `test-hooks`.
#[cfg(feature = "test-hooks")]
#[test]
fn a_legacy_identical_subscribe_replaces_and_replays() {
    /// Two retained messages, on `r/w/a` and `r/w/b`, both matched by
    /// `r/w/+`, subscribed at QoS 1 (both replays read), then the identical
    /// filter again at QoS 0 with Retain Handling 0: the PUBLISHes read up
    /// to a fence sent once the SUBACK is read, as (first byte, topic,
    /// payload), sorted.
    fn two_matches_replayed(level: u8) -> Vec<(u8, Vec<u8>, Vec<u8>)> {
        let broker = Broker::start();
        let mut publisher = connected(&broker, level, b"rw-publisher");
        publish(&mut publisher, level, 1, b"r/w/a", 1, true, b"first");
        publish(&mut publisher, level, 2, b"r/w/b", 1, true, b"second");
        let mut subscriber = connected(&broker, level, b"rw-subscriber");
        subscribe(&mut subscriber, level, 1, b"r/f9", 0, 0);
        subscribe(&mut subscriber, level, 2, b"r/w/+", 1, 1);
        let mut initial: Vec<Vec<u8>> = (0..2)
            .map(|_| forwarded(&mut subscriber, level).payload)
            .collect();
        initial.sort();
        assert!(
            initial == [b"first".to_vec(), b"second".to_vec()],
            "conformance-guard: both-replayed-first ({initial:02x?})"
        );
        subscriber.send(&subscribe_request(level, 3, b"r/w/+", 0));
        let mut seen = Vec::new();
        let mut answered = false;
        loop {
            match subscriber.read() {
                Read1::Packet(0x90, body) if !answered => {
                    let expected: &[u8] = if level == V5 {
                        &[0, 3, 0, 0]
                    } else {
                        &[0, 3, 0]
                    };
                    assert_eq!(body, expected, "conformance-guard: resubscribed-qos0");
                    answered = true;
                    publish(&mut publisher, level, 3, b"r/f9", 1, false, b"fence");
                }
                Read1::Packet(first, body) if first >> 4 == 3 => {
                    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let topic = body[2..2 + length].to_vec();
                    let mut at = 2 + length + if first & 6 != 0 { 2 } else { 0 };
                    if first & 6 != 0 {
                        subscriber.send(&packet(0x40, &body[2 + length..at]));
                    }
                    if level == V5 {
                        let (properties, used) = read_varint(&body[at..]);
                        at += used + properties;
                    }
                    if topic == b"r/f9" {
                        break;
                    }
                    seen.push((first, topic, body[at..].to_vec()));
                }
                other => panic!("conformance-guard: resubscribe-packet ({other:02x?})"),
            }
            assert!(seen.len() <= 6, "conformance-guard: bounded ({seen:02x?})");
        }
        assert!(answered, "conformance-guard: resubscribe-acknowledged");
        seen.sort();
        seen
    }

    let replays = identical_subscribe_replays(V311);
    for kept in [false, true] {
        let (numbers, answered) = stream_during_replacement(V311, kept);
        assert!(
            replays == [(0x31, b"kept".to_vec()), (0x30, b"live".to_vec())]
                && answered
                && uninterrupted(&numbers),
            "conformance-assert: resubscribe-replaces (replays {replays:02x?}; stream during the replacement {numbers:?}, answered {answered}, session kept {kept})"
        );
    }
    // Completion: two retained messages matched by one identical
    // wildcard resubscription are both re-sent, at the replacement QoS 0.
    let both = two_matches_replayed(V311);
    assert!(
        both == [
            (0x31, b"r/w/a".to_vec(), b"first".to_vec()),
            (0x31, b"r/w/b".to_vec(), b"second".to_vec()),
        ],
        "conformance-assert: resubscribe-replays-every-match (an identical r/w/+ at QoS 0 over two retained matches re-sent {both:02x?})"
    );
}

// Holds the replacement at a test barrier: built with `test-hooks`.
#[cfg(feature = "test-hooks")]
#[test]
fn an_identical_subscribe_with_retain_handling_0_resends_the_retained_message() {
    /// Two retained messages, on `r/w/a` and `r/w/b`, both matched by
    /// `r/w/+`, subscribed at QoS 1 (both replays read), then the identical
    /// filter again at QoS 0 with Retain Handling 0: the PUBLISHes read up
    /// to a fence sent once the SUBACK is read, as (first byte, topic,
    /// payload), sorted.
    fn two_matches_replayed(level: u8) -> Vec<(u8, Vec<u8>, Vec<u8>)> {
        let broker = Broker::start();
        let mut publisher = connected(&broker, level, b"rw-publisher");
        publish(&mut publisher, level, 1, b"r/w/a", 1, true, b"first");
        publish(&mut publisher, level, 2, b"r/w/b", 1, true, b"second");
        let mut subscriber = connected(&broker, level, b"rw-subscriber");
        subscribe(&mut subscriber, level, 1, b"r/f9", 0, 0);
        subscribe(&mut subscriber, level, 2, b"r/w/+", 1, 1);
        let mut initial: Vec<Vec<u8>> = (0..2)
            .map(|_| forwarded(&mut subscriber, level).payload)
            .collect();
        initial.sort();
        assert!(
            initial == [b"first".to_vec(), b"second".to_vec()],
            "conformance-guard: both-replayed-first ({initial:02x?})"
        );
        subscriber.send(&subscribe_request(level, 3, b"r/w/+", 0));
        let mut seen = Vec::new();
        let mut answered = false;
        loop {
            match subscriber.read() {
                Read1::Packet(0x90, body) if !answered => {
                    let expected: &[u8] = if level == V5 {
                        &[0, 3, 0, 0]
                    } else {
                        &[0, 3, 0]
                    };
                    assert_eq!(body, expected, "conformance-guard: resubscribed-qos0");
                    answered = true;
                    publish(&mut publisher, level, 3, b"r/f9", 1, false, b"fence");
                }
                Read1::Packet(first, body) if first >> 4 == 3 => {
                    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let topic = body[2..2 + length].to_vec();
                    let mut at = 2 + length + if first & 6 != 0 { 2 } else { 0 };
                    if first & 6 != 0 {
                        subscriber.send(&packet(0x40, &body[2 + length..at]));
                    }
                    if level == V5 {
                        let (properties, used) = read_varint(&body[at..]);
                        at += used + properties;
                    }
                    if topic == b"r/f9" {
                        break;
                    }
                    seen.push((first, topic, body[at..].to_vec()));
                }
                other => panic!("conformance-guard: resubscribe-packet ({other:02x?})"),
            }
            assert!(seen.len() <= 6, "conformance-guard: bounded ({seen:02x?})");
        }
        assert!(answered, "conformance-guard: resubscribe-acknowledged");
        seen.sort();
        seen
    }

    let replays = identical_subscribe_replays(V5);
    for kept in [false, true] {
        let (numbers, answered) = stream_during_replacement(V5, kept);
        assert!(
            replays == [(0x31, b"kept".to_vec()), (0x30, b"live".to_vec())]
                && answered
                && uninterrupted(&numbers),
            "conformance-assert: rh0-resubscribe-resends (replays {replays:02x?}; stream during the replacement {numbers:?}, answered {answered}, session kept {kept})"
        );
    }
    // Completion: two retained messages matched by one identical
    // wildcard resubscription are both re-sent, at the replacement QoS 0.
    let both = two_matches_replayed(V5);
    assert!(
        both == [
            (0x31, b"r/w/a".to_vec(), b"first".to_vec()),
            (0x31, b"r/w/b".to_vec(), b"second".to_vec()),
        ],
        "conformance-assert: rh0-resubscribe-resends-every-match (an identical r/w/+ at QoS 0 over two retained matches re-sent {both:02x?})"
    );
}

/// Two retained messages on `r/s` ("kept") and `r/t` ("second"), with `r/s`
/// first subscribed with Retain Handling 1 (its replay read), then a SUBSCRIBE
/// of the overlapping wildcard `r/+` with Retain Handling 1, twice: the sorted
/// `(topic, payload)` pairs each SUBSCRIBE of `r/+` gets before a fence on
/// `r/f9` published once its SUBACK is read. The first makes a new subscription
/// and must replay both matches; the second finds it existing and replays
/// neither.
fn overlapping_filter_replays() -> [Vec<(Vec<u8>, Vec<u8>)>; 2] {
    let broker = Broker::start();
    let mut publisher = connected(&broker, V5, b"ro-publisher");
    publish(&mut publisher, V5, 1, b"r/s", 1, true, b"kept");
    publish(&mut publisher, V5, 2, b"r/t", 1, true, b"second");
    let mut subscriber = connected(&broker, V5, b"ro-subscriber");
    subscribe(&mut subscriber, V5, 1, b"r/s", 0x11, 1);
    let read = forwarded(&mut subscriber, V5);
    assert!(
        read.topic == b"r/s" && read.payload == b"kept" && read.first == 0x33,
        "conformance-guard: first-replay ({read:02x?})"
    );
    [2u16, 3].map(|packet_id| {
        subscribe(&mut subscriber, V5, packet_id, b"r/+", 0x11, 1);
        publish(
            &mut publisher,
            V5,
            packet_id + 10,
            b"r/f9",
            1,
            false,
            b"fence",
        );
        let mut replays = Vec::new();
        loop {
            let read = forwarded(&mut subscriber, V5);
            if read.topic == b"r/f9" {
                replays.sort();
                return replays;
            }
            assert_eq!(
                read.first & 1,
                1,
                "conformance-guard: replay-retain-flag ({read:02x?})"
            );
            replays.push((read.topic, read.payload));
            assert!(
                replays.len() <= 4,
                "conformance-guard: bounded ({replays:02x?})"
            );
        }
    })
}

#[test]
fn retain_handling_1_replays_only_for_a_new_subscription() {
    let identical = identical_subscribe_replays_with(V5, 0x11, 0x10);
    let [overlapping, repeated] = overlapping_filter_replays();
    assert!(
        identical == [(0x30, b"live".to_vec())]
            && overlapping
                == [
                    (b"r/s".to_vec(), b"kept".to_vec()),
                    (b"r/t".to_vec(), b"second".to_vec()),
                ]
            && repeated.is_empty(),
        "conformance-assert: rh1-existing-not-replayed (the identical filter again {identical:02x?}; a new overlapping filter {overlapping:02x?}, then that filter again {repeated:02x?})"
    );
}

/// Retained messages on `r/n/a` ("first", then "latest-a" in its place),
/// `r/n/b` ("latest-b") and `r/m`, then a subscription of `filter` with
/// `options`: every PUBLISH it reads before a non-retained "marker" on
/// `r/n/a` published once its SUBACK is read, as "topic=payload", sorted
/// (the order of the replays of two topics is not specified).
fn replayed(level: u8, filter: &str, options: u8) -> Vec<String> {
    let broker = Broker::start();
    let mut publisher = connected(&broker, level, b"rn-publisher");
    let retained: [(&[u8], &[u8]); 4] = [
        (b"r/n/a", b"first"),
        (b"r/n/a", b"latest-a"),
        (b"r/n/b", b"latest-b"),
        (b"r/m", b"outside"),
    ];
    for (packet_id, (topic, payload)) in (1..).zip(retained) {
        publish(&mut publisher, level, packet_id, topic, 1, true, payload);
    }
    let mut subscriber = connected(&broker, level, b"rn-subscriber");
    subscribe(&mut subscriber, level, 1, filter.as_bytes(), options, 1);
    publish(&mut publisher, level, 5, b"r/n/a", 1, false, b"marker");
    let mut seen = Vec::new();
    loop {
        let read = forwarded(&mut subscriber, level);
        if read.payload == b"marker" {
            break;
        }
        seen.push(format!(
            "{}={}",
            String::from_utf8_lossy(&read.topic),
            String::from_utf8_lossy(&read.payload)
        ));
        assert!(seen.len() <= 6, "conformance-guard: bounded ({seen:?})");
    }
    seen.sort();
    seen
}

/// The filters of `replayed`, each with what it must replay: the latest
/// retained message of every topic it matches, and nothing else.
const REPLAYS: [(&str, &[&str]); 2] = [
    ("r/n/a", &["r/n/a=latest-a"]),
    ("r/n/+", &["r/n/a=latest-a", "r/n/b=latest-b"]),
];

#[test]
fn retain_handling_0_sends_the_retained_message() {
    for (filter, expected) in REPLAYS {
        let seen = replayed(V5, filter, 0x01);
        assert_eq!(
            seen, expected,
            "conformance-assert: rh0-retained-sent ({filter})"
        );
    }
}

#[test]
fn a_legacy_new_subscription_gets_the_retained_message() {
    for (filter, expected) in REPLAYS {
        let seen = replayed(V311, filter, 0x01);
        assert_eq!(
            seen, expected,
            "conformance-assert: legacy-new-subscription-replay ({filter})"
        );
    }
}

struct EmptyRetainedCheck {
    fresh_row: RetainedRow,
    fresh_reads: Vec<Forwarded>,
    seeded_row: RetainedRow,
    seeded_reads: Vec<Forwarded>,
}

/// Exercises empty retained publications on BOTH a fresh topic (never seeded)
/// and a previously seeded topic: inspects the durable retained table
/// immediately after each empty retained PUBLISH, and checks that a fresh
/// subscriber receives only live deliveries.
fn empty_retained_not_stored(level: u8) -> EmptyRetainedCheck {
    let broker = Broker::start();
    let mut publisher = connected(&broker, level, b"empty-publisher");
    // 1. Fresh topic: never held a retained message.
    assert_eq!(
        retained_row(&broker.dir, b"r/fresh"),
        RetainedRow::Absent,
        "conformance-guard: fresh-topic-empty"
    );
    publish(&mut publisher, level, 1, b"r/fresh", 1, true, b"");
    let fresh_row = retained_row(&broker.dir, b"r/fresh");
    let fresh_reads = drained_after_subscribe(&broker, level, b"r/fresh", 0x01);
    // 2. Seeded topic: previously held "old", confirmed via control and store.
    publish(&mut publisher, level, 2, b"r/c", 1, true, b"old");
    let mut control = connected(&broker, level, b"empty-control");
    subscribe(&mut control, level, 1, b"r/c", 0x01, 1);
    let stored = forwarded(&mut control, level);
    assert!(
        stored.payload == b"old"
            && stored.first & 1 == 1
            && retained_row(&broker.dir, b"r/c") == RetainedRow::Present(b"old".to_vec()),
        "conformance-guard: retained-stored ({stored:02x?})"
    );
    publish(&mut publisher, level, 3, b"r/c", 1, true, b"");
    let seeded_row = retained_row(&broker.dir, b"r/c");
    let seeded_reads = drained_after_subscribe(&broker, level, b"r/c", 0x01);
    EmptyRetainedCheck {
        fresh_row,
        fresh_reads,
        seeded_row,
        seeded_reads,
    }
}

#[test]
fn an_empty_retained_publish_is_not_stored() {
    let r = empty_retained_not_stored(V5);
    assert!(
        r.fresh_row == RetainedRow::Absent
            && payloads(&r.fresh_reads) == [b"live".to_vec(), b"marker".to_vec()]
            && r.seeded_row == RetainedRow::Absent
            && payloads(&r.seeded_reads) == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: empty-retained-not-stored (fresh row {:?}, wire {:02x?}; seeded row {:?}, wire {:02x?})",
        r.fresh_row,
        r.fresh_reads,
        r.seeded_row,
        r.seeded_reads
    );
}

#[test]
fn a_legacy_empty_retained_publish_is_not_stored() {
    let r = empty_retained_not_stored(V311);
    assert!(
        r.fresh_row == RetainedRow::Absent
            && payloads(&r.fresh_reads) == [b"live".to_vec(), b"marker".to_vec()]
            && r.seeded_row == RetainedRow::Absent
            && payloads(&r.seeded_reads) == [b"live".to_vec(), b"marker".to_vec()],
        "conformance-assert: legacy-empty-retained-not-stored (fresh row {:?}, wire {:02x?}; seeded row {:?}, wire {:02x?})",
        r.fresh_row,
        r.fresh_reads,
        r.seeded_row,
        r.seeded_reads
    );
}

// -- Slice 5: a non-retained PUBLISH, a QoS 0 retained PUBLISH ----------

/// What a non-retained QoS 1 "plain" leaves: on `r/n`, which holds the
/// retained "old", the first PUBLISH a later subscriber reads (a live one
/// follows its SUBACK); on `r/e`, which holds none, the retained row, and
/// every delivery a later subscriber reads up to a marker. With `stored`, the
/// store has each of these messages, for a receiver whose session is kept;
/// without it, none leaves the memory but "old".
fn after_plain(level: u8, stored: bool) -> (Forwarded, RetainedRow, Vec<Forwarded>) {
    let broker = Broker::start();
    let mut receiver = stored.then(|| {
        let mut receiver = persistent(&broker, level, b"plain-receiver").0;
        subscribe(&mut receiver, level, 1, b"r/n", 1, 1);
        subscribe(&mut receiver, level, 2, b"r/e", 1, 1);
        receiver
    });
    let mut publisher = connected(&broker, level, b"plain-publisher");
    publish(&mut publisher, level, 1, b"r/n", 1, true, b"old");
    publish(&mut publisher, level, 2, b"r/n", 1, false, b"plain");
    publish(&mut publisher, level, 3, b"r/e", 1, false, b"plain");
    if let Some(receiver) = receiver.as_mut() {
        let read = [(); 3].map(|()| forwarded(receiver, level).payload);
        assert_eq!(
            read,
            [b"old".to_vec(), b"plain".to_vec(), b"plain".to_vec()],
            "conformance-guard: received"
        );
    }
    (
        first_after_subscribe(&broker, level, b"r/n", 0x01),
        retained_row(&broker.dir, b"r/e"),
        drained_after_subscribe(&broker, level, b"r/e", 0x01),
    )
}

#[test]
fn a_non_retained_publish_leaves_the_retained_message() {
    for stored in [false, true] {
        let (seeded, empty_row, empty_reads) = after_plain(V5, stored);
        assert!(
            seeded.payload == b"old"
                && seeded.first & 1 == 1
                && empty_row == RetainedRow::Absent
                && payloads(&empty_reads) == [b"live".to_vec(), b"marker".to_vec()],
            "conformance-assert: non-retained-keeps-retained (stored {stored}; seeded topic {seeded:02x?}; topic without one: row {empty_row:?}, wire {empty_reads:02x?})"
        );
    }
}

#[test]
fn a_legacy_non_retained_publish_leaves_the_retained_message() {
    for stored in [false, true] {
        let (seeded, empty_row, empty_reads) = after_plain(V311, stored);
        assert!(
            seeded.payload == b"old"
                && seeded.first & 1 == 1
                && empty_row == RetainedRow::Absent
                && payloads(&empty_reads) == [b"live".to_vec(), b"marker".to_vec()],
            "conformance-assert: legacy-non-retained-keeps-retained (stored {stored}; seeded topic {seeded:02x?}; topic without one: row {empty_row:?}, wire {empty_reads:02x?})"
        );
    }
}

#[test]
fn a_legacy_qos0_retained_publish_discards_the_retained_message() {
    let broker = Broker::start();
    let mut publisher = connected(&broker, V311, b"q0-publisher");
    publish(&mut publisher, V311, 1, b"r/z", 1, true, b"old");
    // "old" is stored: a control subscriber gets it replayed with RETAIN 1.
    let mut control = connected(&broker, V311, b"q0-control");
    subscribe(&mut control, V311, 1, b"r/z", 1, 1);
    let stored = forwarded(&mut control, V311);
    assert!(
        stored.payload == b"old" && stored.first & 1 == 1,
        "conformance-guard: retained-stored ({stored:02x?})"
    );
    // A QoS 0 retained "new", then, on the same connection, a SUBSCRIBE of
    // the topic: the replay it gets is read after the SUBACK.
    let mut body = Vec::new();
    bytes_field(b"r/z", &mut body);
    body.extend_from_slice(b"new");
    publisher.send(&packet(0x31, &body));
    subscribe(&mut publisher, V311, 2, b"r/z", 1, 1);
    let mut live = connected(&broker, V311, b"q0-live");
    publish(&mut live, V311, 40, b"r/z", 1, false, b"live");
    publish(&mut live, V311, 41, b"r/z", 1, false, b"marker");
    // Every delivery up to the marker: "old" may come neither before nor
    // after the live one.
    let mut reads = Vec::new();
    while reads.len() < 6 {
        let read = forwarded(&mut publisher, V311);
        let last = read.payload == b"marker";
        reads.push(read);
        if last {
            break;
        }
    }
    assert!(
        reads.last().is_some_and(|read| read.payload == b"marker")
            && reads.iter().all(|read| read.payload != b"old"),
        "conformance-assert: legacy-qos0-retained-discards ({reads:02x?})"
    );
}

#[test]
fn a_first_qos2_delivery_has_dup_0() {
    // From memory, then from the store.
    for kept in [false, true] {
        let broker = Broker::start();
        let mut subscriber = if kept {
            persistent(&broker, V5, b"dup-subscriber").0
        } else {
            connected(&broker, V5, b"dup-subscriber")
        };
        subscribe(&mut subscriber, V5, 1, b"d/2", 2, 2);
        let mut publisher = connected(&broker, V5, b"dup-publisher");
        publish(&mut publisher, V5, 1, b"d/2", 2, false, b"first");
        let read = forwarded(&mut subscriber, V5);
        assert_eq!(read.payload, b"first", "conformance-guard: delivered");
        assert_eq!(
            read.first, 0x34,
            "conformance-assert: qos2-first-dup-0 ({read:02x?})"
        );
    }
}

#[test]
fn a_legacy_live_delivery_has_retain_0() {
    // From memory, then from the store.
    for kept in [false, true] {
        let broker = Broker::start();
        let mut subscriber = if kept {
            persistent(&broker, V311, b"live-subscriber").0
        } else {
            connected(&broker, V311, b"live-subscriber")
        };
        subscribe(&mut subscriber, V311, 1, b"r/l", 1, 1);
        let mut publisher = connected(&broker, V311, b"live-publisher");
        publish(&mut publisher, V311, 1, b"r/l", 1, true, b"retained-live");
        publish(&mut publisher, V311, 2, b"r/l", 1, false, b"plain-live");
        let reads = [
            forwarded(&mut subscriber, V311),
            forwarded(&mut subscriber, V311),
        ]
        .map(|read| (read.first, read.payload));
        assert_eq!(
            reads,
            [
                (0x32, b"retained-live".to_vec()),
                (0x32, b"plain-live".to_vec())
            ],
            "conformance-assert: legacy-live-retain-0 ({reads:02x?})"
        );
    }
}

/// A QoS 1 PUBLISH received with `incoming_dup`, forwarded to a subscriber
/// whose session outlives its connection and which does not acknowledge it:
/// the first send, then the send again once the session is resumed.
fn forwarded_after_incoming_dup(level: u8, incoming_dup: bool) -> [Forwarded; 2] {
    let broker = Broker::start();
    let (mut subscriber, _) = persistent(&broker, level, b"dup-subscriber");
    subscribe(&mut subscriber, level, 1, b"d/1", 1, 1);
    let mut publisher = connected(&broker, level, b"dup-publisher");
    let mut body = Vec::new();
    bytes_field(b"d/1", &mut body);
    body.extend_from_slice(&7u16.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(b"again");
    publisher.send(&packet(if incoming_dup { 0x3a } else { 0x32 }, &body));
    assert!(
        matches!(publisher.read(), Read1::Packet(0x40, ack) if ack[..2] == [0, 7]),
        "conformance-guard: publisher-puback"
    );
    let first = unacknowledged(&mut subscriber, level);
    assert_eq!(first.payload, b"again", "conformance-guard: delivered");
    // The connection is lost before the PUBACK.
    drop(subscriber);
    std::thread::sleep(Duration::from_millis(300));
    let (mut resumed, present) = persistent(&broker, level, b"dup-subscriber");
    assert!(present, "conformance-guard: resumed");
    [first, unacknowledged(&mut resumed, level)]
}

/// The first send is a first send whatever the DUP it was received with;
/// the send again, of the same message and Packet Identifier, has DUP 1.
fn first_send_dup_0_then_dup_1(sends: &[Forwarded; 2]) -> bool {
    let [first, again] = sends;
    first.first == 0x32
        && again.first == 0x3a
        && again.packet_id == first.packet_id
        && again.payload == first.payload
}

#[test]
fn an_incoming_dup_is_not_propagated() {
    for incoming_dup in [true, false] {
        let sends = forwarded_after_incoming_dup(V5, incoming_dup);
        assert!(
            first_send_dup_0_then_dup_1(&sends),
            "conformance-assert: dup-not-propagated (incoming_dup={incoming_dup}: {sends:02x?})"
        );
    }
}

#[test]
fn a_legacy_incoming_dup_is_not_propagated() {
    for incoming_dup in [true, false] {
        let sends = forwarded_after_incoming_dup(V311, incoming_dup);
        assert!(
            first_send_dup_0_then_dup_1(&sends),
            "conformance-assert: legacy-dup-not-propagated (incoming_dup={incoming_dup}: {sends:02x?})"
        );
    }
}

/// A session made at level 5 with a Retain As Published subscription, then
/// resumed at level 4: both RETAIN=1 and RETAIN=0 publications made while
/// offline, then live after resume, reach it with RETAIN 0.
#[test]
fn a_level_5_rap_route_resumed_at_level_4_gets_retain_0() {
    let broker = Broker::start();
    let (mut first, _) = persistent(&broker, V5, b"cross-level");
    // QoS 1, Retain As Published 1.
    subscribe(&mut first, V5, 1, b"r/x", 0x09, 1);
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut publisher = connected(&broker, V5, b"cross-publisher");
    publish(&mut publisher, V5, 1, b"r/x", 1, true, b"retained-offline");
    publish(&mut publisher, V5, 2, b"r/x", 1, false, b"plain-offline");
    let (mut resumed, present) = persistent(&broker, V311, b"cross-level");
    assert!(present, "conformance-guard: resumed-at-level-4");
    publish(&mut publisher, V5, 3, b"r/x", 1, true, b"retained-live");
    publish(&mut publisher, V5, 4, b"r/x", 1, false, b"plain-live");
    let reads = [
        forwarded(&mut resumed, V311),
        forwarded(&mut resumed, V311),
        forwarded(&mut resumed, V311),
        forwarded(&mut resumed, V311),
    ]
    .map(|read| (read.first, read.payload));
    assert_eq!(
        reads,
        [
            (0x32, b"retained-offline".to_vec()),
            (0x32, b"plain-offline".to_vec()),
            (0x32, b"retained-live".to_vec()),
            (0x32, b"plain-live".to_vec()),
        ],
        "conformance-assert: legacy-resumed-rap-retain-0 ({reads:02x?})"
    );
}

/// A Mosquitto bridge says what it is by its protocol level, 0x84, and is
/// connected at once with what Mosquitto gives it: its own messages do not
/// come back to it, whichever of its filters they match, and a live message
/// keeps its RETAIN flag. A client of level 4 on the same broker has
/// neither.
#[test]
fn a_mosquitto_bridge_gets_no_echo_and_the_retain_flag() {
    const BRIDGE: u8 = 0x80 | V311;
    {
        let broker = Broker::start_with(&[]);
        let mut client = connected(&broker, V5, b"client");
        for (level, own, flag) in [(BRIDGE, false, 1), (V311, true, 0)] {
            let name = format!("remote-{level}");
            let mut remote = connected(&broker, level, name.as_bytes());
            // More filters than one request of the core holds, in one packet.
            let mut body = vec![0, 1];
            for n in 0..40 {
                bytes_field(format!("{level}/{n}").as_bytes(), &mut body);
                body.push(1);
            }
            remote.send(&packet(0x82, &body));
            let granted = [&[0, 1][..], &[1; 40]].concat();
            assert_eq!(remote.read(), Read1::Packet(0x90, granted));
            for (n, qos) in [(0, 1), (39, 1), (39, 0)] {
                let topic = format!("{level}/{n}");
                let topic = topic.as_bytes();
                let place = format!("level {level:#x}, qos {qos}");
                let mut body = Vec::new();
                bytes_field(topic, &mut body);
                let id = body.len()..body.len() + 2;
                body.extend_from_slice(b"\0\x02own");
                remote.send(&packet(0x33, &body));
                // Its PUBACK, and its message where it comes back to it.
                let mut echoes = 0;
                for _ in 0..1 + usize::from(own) {
                    match remote.read() {
                        Read1::Packet(0x40, ack) => assert_eq!(ack, [0, 2], "{place}"),
                        Read1::Packet(0x32, echo) if echo.ends_with(b"own") => {
                            remote.send(&packet(0x40, &echo[id.clone()]));
                            echoes += 1;
                        }
                        other => panic!("{place}: {other:02x?}"),
                    }
                }
                assert_eq!(echoes, usize::from(own), "{place}");
                if qos == 1 {
                    publish(&mut client, V5, 1, topic, 1, true, b"other");
                } else {
                    let mut body = Vec::new();
                    bytes_field(topic, &mut body);
                    body.extend_from_slice(b"\0other");
                    client.send(&packet(0x31, &body));
                }
                let read = forwarded(&mut remote, V311);
                assert_eq!(read.payload, b"other", "{place}");
                assert_eq!(read.first, 0x30 | qos << 1 | flag, "{place}");
            }
        }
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

/// A message stored at QoS 0 keeps its place across a restart: a live one
/// published once its session is back waits for it, though the store is not
/// read that far before the messages at QoS 1 ahead of it are acknowledged:
/// as many as one read brings.
#[test]
fn a_qos0_message_does_not_pass_the_one_stored_before_a_restart() {
    // Its session lasts 300 s, with a Receive Maximum of 1.
    let back = |broker: &Broker| {
        let mut body = Vec::new();
        bytes_field(b"MQTT", &mut body);
        body.extend_from_slice(&[V5, 0x00, 0, 60, 8, 0x11, 0, 0, 0x01, 0x2c, 0x21, 0, 1]);
        bytes_field(b"subscriber", &mut body);
        let mut client = Client::open(broker);
        client.send(&packet(0x10, &body));
        let read = client.read();
        assert!(is_success(&read), "{read:02x?}");
        client
    };
    for storage in ["durable", "log"] {
        let extra = ["--storage-mode", storage];
        let broker = Broker::start_with(&extra);
        let mut subscriber = back(&broker);
        subscribe(&mut subscriber, V5, 1, b"r/u", 1, 1);
        subscribe(&mut subscriber, V5, 2, b"r/t", 0, 0);
        subscriber.send(&packet(0xe0, &[]));
        assert_eq!(subscriber.read(), Read1::Closed);
        let mut publisher = connected(&broker, V5, b"publisher");
        for packet_id in 1..=8 {
            publish(&mut publisher, V5, packet_id, b"r/u", 1, false, b"x");
        }
        publisher.send(&packet(0x31, b"\0\x03r/t\0a"));
        // Its answer says that the store holds what came before it.
        publish(&mut publisher, V5, 9, b"r/nobody", 1, false, b"");
        let broker = Broker::start_at(broker.stop(), &extra, true);

        let mut subscriber = back(&broker);
        let first = unacknowledged(&mut subscriber, V5);
        assert_eq!(first.payload, b"x", "{storage}");
        let mut publisher = connected(&broker, V5, b"publisher");
        publisher.send(&packet(0x30, b"\0\x03r/t\0b"));
        publish(&mut publisher, V5, 1, b"r/nobody", 1, false, b"");
        subscriber.send(&packet(0x40, &first.packet_id.unwrap().to_be_bytes()));
        let read = [0; 9].map(|_| forwarded(&mut subscriber, V5).payload);
        assert_eq!(read.concat(), b"xxxxxxxab", "{storage}");
    }
}

/// The store has no room for a retained message at QoS 0 that a connected
/// client has read: whoever subscribes afterwards gets no older value of the
/// topic ([MQTT-3.3.1-7] of MQTT 3.1.1, [MQTT-3.3.1-5] of MQTT 5). Its
/// publisher stays, or leaves at once and its session with it.
#[test]
fn a_qos0_message_the_store_has_no_room_for_leaves_no_older_value() {
    let mut large = b"\0\x03r/t\0".to_vec();
    large.resize(large.len() + 600_000, b'b');
    for storage in ["durable", "log"] {
        for leaves in [false, true] {
            // The retained messages have less than 600,000 bytes of it.
            let broker =
                Broker::start_with(&["--storage-mode", storage, "--stored-messages-limit", "1M"]);
            let [mut reader, mut publisher, mut other, mut later] =
                [&b"reader"[..], b"publisher", b"other", b"later"]
                    .map(|id| connected(&broker, V5, id));
            subscribe(&mut reader, V5, 1, b"r/t", 1, 1);
            publish(&mut other, V5, 1, b"r/t", 1, true, b"a");
            assert_eq!(forwarded(&mut reader, V5).payload, b"a");
            publisher.send(&packet(0x31, &large));
            if leaves {
                publisher.send(&packet(0xe0, &[]));
                assert_eq!(publisher.read(), Read1::Closed);
            }
            assert_eq!(forwarded(&mut reader, V5).payload.len(), 600_000);
            subscribe(&mut later, V5, 1, b"r/t", 1, 1);
            publish(&mut other, V5, 2, b"r/t", 1, false, b"c");
            let read = forwarded(&mut later, V5);
            assert_eq!(
                (read.first & 1, &read.payload[..]),
                (0, &b"c"[..]),
                "{storage}, leaves: {leaves}"
            );
        }
    }
}

/// The store has room for the value of a retained message at QoS 0, not for
/// the copy of an absent session: the value replaces the one before it, and
/// the absent session misses the message, as QoS 0 allows.
#[test]
fn a_qos0_message_is_retained_without_the_copy_the_store_has_no_room_for() {
    for storage in ["durable", "log"] {
        let broker =
            Broker::start_with(&["--storage-mode", storage, "--stored-messages-limit", "1M"]);
        let [mut reader, mut publisher, mut later] =
            [&b"reader"[..], b"publisher", b"later"].map(|id| connected(&broker, V5, id));
        subscribe(&mut reader, V5, 1, b"r/t", 1, 1);
        publish(&mut publisher, V5, 1, b"r/t", 1, true, b"a");
        assert_eq!(forwarded(&mut reader, V5).payload, b"a");
        // It asks for no retained message (Retain Handling 2).
        let (mut absent, _) = persistent(&broker, V5, b"absent");
        subscribe(&mut absent, V5, 1, b"r/#", 0x21, 1);
        absent.send(&packet(0xe0, &[]));
        assert_eq!(absent.read(), Read1::Closed);
        // Its message takes what "a" leaves of the messages' share, 1,280
        // bytes a message besides its topic and its payload, and the ClientID
        // of its publisher for a retained one.
        let taken = 2 * (1_280 + 3) + 1 + b"publisher".len();
        let rest = vec![b'x'; broker.share("message_bytes") - taken];
        publish(&mut publisher, V5, 2, b"r/f", 1, false, &rest);
        publisher.send(&packet(0x32, b"\0\x03r/f\0\x03\0"));
        let refused = publisher.read();
        assert!(
            matches!(&refused, Read1::Packet(0x40, body) if body[2] == 0x97),
            "conformance-guard: the store is full ({refused:02x?})"
        );
        publisher.send(&packet(0x31, b"\0\x03r/t\0b"));
        assert_eq!(forwarded(&mut reader, V5).payload, b"b");

        let (mut absent, present) = persistent(&broker, V5, b"absent");
        assert!(present, "{storage}");
        assert_eq!(forwarded(&mut absent, V5).payload.len(), rest.len());
        // There is room again once its acknowledgement is stored.
        let granted = (1..=200).any(|packet_id| {
            std::thread::sleep(Duration::from_millis(10));
            later.send(&subscribe_request(V5, packet_id, b"r/t", 1));
            matches!(later.read(), Read1::Packet(0x90, body) if body[3] == 1)
        });
        assert!(granted, "{storage}");
        let read = forwarded(&mut later, V5);
        assert_eq!(
            (read.first & 1, &read.payload[..]),
            (1, &b"b"[..]),
            "{storage}"
        );
        publish(&mut publisher, V5, 4, b"r/t", 1, false, b"c");
        assert_eq!(forwarded(&mut absent, V5).payload, b"c", "{storage}");
    }
}

/// A Will at QoS 0 with RETAIN that the store has no room for prevents no
/// session from ending: it is published, once, when there is room.
#[test]
fn a_will_at_qos0_waits_for_the_room_to_be_retained() {
    for storage in ["durable", "log"] {
        let broker =
            Broker::start_with(&["--storage-mode", storage, "--stored-messages-limit", "1M"]);
        let [mut reader, mut publisher, mut later] =
            [&b"reader"[..], b"publisher", b"later"].map(|id| connected(&broker, V5, id));
        subscribe(&mut reader, V5, 1, b"r/t", 1, 1);
        // Less than the share of the retained messages, and more with the Will.
        let most = vec![b'x'; broker.share("retained_bytes") - 20_000];
        publish(&mut publisher, V5, 1, b"r/f", 1, true, &most);
        let mut will = vec![0];
        bytes_field(b"r/t", &mut will);
        bytes_field(&vec![b'w'; 30_000], &mut will);
        let mut lost = Client::open(&broker);
        lost.send(&packet(0x10, &connect_body(V5, 0x26, b"lost", &will)));
        let read = lost.read();
        assert!(is_success(&read), "{read:02x?}");
        drop(lost);
        let deferred = || {
            std::fs::read_to_string(broker.dir.join("events.jsonl"))
                .is_ok_and(|events| events.contains("will_deferred"))
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !deferred() {
            assert!(Instant::now() < deadline, "{storage}");
            std::thread::sleep(Duration::from_millis(10));
        }
        publish(&mut publisher, V5, 2, b"r/f", 1, true, b"");
        let read = forwarded(&mut reader, V5);
        assert_eq!((read.first, read.payload.len()), (0x30, 30_000));
        subscribe(&mut later, V5, 1, b"r/t", 1, 1);
        let read = forwarded(&mut later, V5);
        assert_eq!((read.first, read.payload.len()), (0x31, 30_000));
        publish(&mut publisher, V5, 3, b"r/t", 1, false, b"c");
        assert_eq!(forwarded(&mut reader, V5).payload, b"c", "{storage}");
    }
}

/// The broker is killed before the store commits a retained message at QoS
/// 0 that a connected session has read, with RETAIN 0. That session does
/// not read it again, the absent one misses it, as QoS 0 allows, and the
/// value retained before it is still there.
// Holds the command at a test barrier: built with `test-hooks`.
#[cfg(feature = "test-hooks")]
#[test]
fn a_kill_before_the_commit_of_a_retained_qos0_message_repeats_nothing() {
    const POINT: &str = "retained.prepared";
    let control = std::env::temp_dir().join(format!(
        "mqttiumd-retained-control-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&control).expect("control dir");
    let mut broker = Broker::start_with(&[
        "--test-control",
        control.to_str().unwrap(),
        "--test-pause",
        POINT,
    ]);
    let mut publisher = connected(&broker, V311, b"publisher");
    publish(&mut publisher, V311, 1, b"r/t", 1, true, b"old");
    let mut sessions = [&b"present"[..], b"absent"].map(|id| {
        let (mut client, _) = persistent(&broker, V311, id);
        subscribe(&mut client, V311, 1, b"r/t", 0, 0);
        assert_eq!(forwarded(&mut client, V311).payload, b"old");
        client
    });
    sessions[1].send(&packet(0xe0, &[]));
    assert_eq!(sessions[1].read(), Read1::Closed);
    publisher.send(&packet(0x31, b"\0\x03r/ta"));
    let read = forwarded(&mut sessions[0], V311);
    assert_eq!((read.first, &read.payload[..]), (0x30, &b"a"[..]));
    let deadline = Instant::now() + Duration::from_secs(5);
    while barrier_hits(&broker, POINT) == 0 {
        assert!(Instant::now() < deadline, "never held");
        std::thread::sleep(Duration::from_millis(5));
    }
    broker.remove_on_drop = false;
    let dir = broker.dir.clone();
    drop(broker);

    let broker = Broker::start_at(dir, &[], true);
    let mut sessions = [&b"present"[..], b"absent"].map(|id| {
        let (client, present) = persistent(&broker, V311, id);
        assert!(present);
        client
    });
    let mut new = connected(&broker, V311, b"new");
    subscribe(&mut new, V311, 1, b"r/t", 0, 0);
    let read = forwarded(&mut new, V311);
    assert_eq!((read.first, &read.payload[..]), (0x31, &b"old"[..]));
    let mut publisher = connected(&broker, V311, b"publisher");
    publisher.send(&packet(0x30, b"\0\x03r/tb"));
    for client in &mut sessions {
        assert_eq!(forwarded(client, V311).payload, b"b");
    }
    let _ = std::fs::remove_dir_all(&control);
}
