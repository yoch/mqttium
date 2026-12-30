//! The broker's behaviour AT its current production limits, on the wire,
//! against the real executable (record 0051 raised the limits; the
//! frozen receptions sized for the former ones are not played, record
//! 0044). Each test drives the broker to a limit with ordinary MQTT 5
//! traffic, and asserts both sides of it: the last unit the limit admits
//! is accepted and served, the next one is refused with the reason code
//! and the event the product documents, and once the holder releases the
//! capacity it is usable again.
//!
//! The limits are the production constants, not stand-ins: the ones a
//! build with or without `test-hooks` shares (sessions, references,
//! receipts, retained topics, targets, output places, TLS handshakes);
//! the connection limit, which a `test-hooks` build lowers by default, is
//! given on the command line where a test depends on it. Reason codes are
//! those of the MQTT 5 specification (`docs/spec/`) and of
//! `docs/product-tcp.md`: 0x97 Quota exceeded for a refused session,
//! publication or Will CONNECT.
#![cfg(target_os = "linux")]

#[path = "support/recorded.rs"]
mod recorded;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The production limits (record 0051, `docs/product-tcp.md`), and the least
/// number of sessions a broker has by default, which the tests that fill them
/// write.
const SESSIONS: usize = 4_096;
const REFERENCES: usize = 65_536;
const RECEIPT_SLOTS: usize = 65_536;
/// The two limits above, for the tests that fill the store: by default it takes
/// 180,000 messages, 100,000 of them retained.
const SMALL_STORE: &str =
    "mqttiumd_max_stored_messages 65536\nmqttiumd_max_retained_messages 4096\n";
/// As many receivers as a command names one by one; left out, their limit is
/// the number of sessions.
const TARGETS: usize = 1_024;
/// A limit that is a setting is reached as well when it is low.
const FEW: usize = 128;
const OUTPUT_SLOTS: usize = 256;
/// `mqttiumd_tls_max_handshakes` and `mqttiumd_tls_handshake_timeout` where a
/// test reaches them.
const TLS_HANDSHAKES: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const CONNECTIONS: usize = 4_096;

/// Quota exceeded.
const QUOTA_EXCEEDED: u8 = 0x97;
/// Infinite Session Expiry Interval.
const KEEP: u32 = 0xFFFF_FFFF;

// -- The broker -------------------------------------------------------------

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
    /// The events file of this run (a restart writes a new one).
    events: PathBuf,
    extra: Vec<String>,
    keep_dir: bool,
    /// The records read so far, the bytes of the file they came from, and
    /// that file's inode.
    read: std::sync::Mutex<(usize, Vec<Value>, u64)>,
}

fn configuration(dir: &std::path::Path, lines: &str) -> PathBuf {
    let conf = dir.join("mosquitto.conf");
    std::fs::write(&conf, format!("allow_anonymous true\n{lines}")).unwrap();
    conf
}

impl Broker {
    fn start(extra: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-limits-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let mut extra: Vec<String> = extra.iter().map(|s| (*s).to_owned()).collect();
        // The production connection limit, which a `test-hooks` build
        // lowers to sixteen by default.
        if !extra.iter().any(|arg| arg == "--max-connections") {
            extra.extend(["--max-connections".to_owned(), CONNECTIONS.to_string()]);
        }
        Self::run(dir, extra, 0)
    }

    /// A broker whose configuration file holds `lines`.
    fn configured(lines: &str, extra: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-limits-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let conf = configuration(&dir, lines);
        let mut all = vec!["-c".to_owned(), conf.to_str().unwrap().to_owned()];
        all.extend(extra.iter().map(|s| (*s).to_owned()));
        Self::run(dir, all, 0)
    }

    /// A broker of `SESSIONS` sessions, whatever the memory.
    fn with_sessions() -> Self {
        Self::configured(
            &format!("global_max_clients {SESSIONS}\n"),
            &["--max-connections", &CONNECTIONS.to_string()],
        )
    }

    /// A broker whose messages have `receivers` receivers at most, and that
    /// keeps `FEW` retained topics.
    fn with_receivers(receivers: usize) -> Self {
        Self::configured(
            &format!("mqttiumd_max_receivers {receivers}\nmqttiumd_max_retained_messages {FEW}\n"),
            &["--max-connections", &CONNECTIONS.to_string()],
        )
    }

    /// Its configuration file holds `lines` from its next start.
    fn configure(&self, lines: &str) {
        configuration(&self.dir, lines);
    }

    /// The broker killed (SIGKILL), then started again on the same store.
    fn restart(mut self) -> Self {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.keep_dir = true;
        let run = NEXT.fetch_add(1, Ordering::Relaxed) + 1;
        Self::run(self.dir.clone(), self.extra.clone(), run)
    }

    /// The broker stopped (SIGTERM), which keeps the volatile store too, then
    /// started again on the same store.
    fn stop_and_start(mut self) -> Self {
        let child = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(child, nix::sys::signal::Signal::SIGTERM).unwrap();
        assert!(self.child.wait().unwrap().success(), "a clean stop");
        self.restart()
    }

    fn run(dir: PathBuf, extra: Vec<String>, run: u64) -> Self {
        let events = dir.join(format!("events-{run}.jsonl"));
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(more) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(more.split_whitespace());
        }
        command.args([
            if run == 0 { "--db" } else { "--existing-db" },
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            events.to_str().unwrap(),
        ]);
        // Every record, unless the test names the level.
        if !extra.iter().any(|arg| arg == "--event-level") {
            command.args(["--event-level", "audit"]);
        }
        command.args(&extra);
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
            child,
            addr,
            dir,
            events,
            extra,
            keep_dir: false,
            read: std::sync::Mutex::new((0, Vec::new(), 0)),
        }
    }

    /// Every record written so far; complete lines only, each parsed once.
    fn events(&self) -> Vec<Value> {
        self.events_refresh();
        self.read.lock().unwrap().1.clone()
    }

    /// Parses the records written since the last read.
    fn events_refresh(&self) {
        use std::os::unix::fs::MetadataExt;
        let mut read = self.read.lock().unwrap();
        let (bytes, inode) = std::fs::File::open(&self.events)
            .and_then(|mut file| {
                let inode = file.metadata()?.ino();
                let mut bytes = Vec::new();
                file.read_to_end(&mut bytes)?;
                Ok((bytes, inode))
            })
            .unwrap_or_default();
        // A rotation renames the file and starts a new one: told by the
        // inode, as the new file may already be longer than the part of
        // the previous one read (a fill of thousands of sessions writes
        // the 16 MiB between two reads).
        // An absent file (between the rename and the creation) reads as
        // empty with no inode: the next read takes the new file whole.
        let rotated = bytes.len() < read.0 || (inode != 0 && read.2 != 0 && inode != read.2);
        read.2 = inode;
        if rotated {
            // Rotated (16 MiB): the rest of the previous file, then the new.
            let mut previous = self.events.clone().into_os_string();
            previous.push(".previous");
            let old = std::fs::read(previous).unwrap_or_default();
            let fresh: Vec<Value> = old
                .get(read.0..)
                .unwrap_or_default()
                .split(|&b| b == b'\n')
                .filter_map(|line| serde_json::from_slice(line).ok())
                .collect();
            read.1.extend(fresh);
            read.0 = 0;
        }
        if let Some(end) = bytes[read.0.min(bytes.len())..]
            .iter()
            .rposition(|&b| b == b'\n')
        {
            let end = read.0 + end + 1;
            let fresh: Vec<Value> = bytes[read.0..end]
                .split(|&b| b == b'\n')
                .filter_map(|line| serde_json::from_slice(line).ok())
                .collect();
            read.1.extend(fresh);
            read.0 = end;
        }
    }

    /// `look` over every record written so far, without a copy of them.
    fn with_events<T>(&self, look: impl FnOnce(&[Value]) -> T) -> T {
        // Brings the records read up to date, then looks at them.
        self.events_refresh();
        look(&self.read.lock().unwrap().1)
    }

    /// The details of the readiness record: the effective limits.
    fn ready(&self) -> Value {
        self.wait_event("the ready record", Duration::from_secs(10), |e| {
            kind(e) == "ready"
        })["details"]
            .clone()
    }

    /// The sequence number of the last record written so far.
    fn mark(&self) -> u64 {
        self.with_events(|events| events.iter().map(seq).max().unwrap_or(0))
    }

    fn events_after(&self, mark: u64) -> Vec<Value> {
        self.with_events(|events| events.iter().filter(|e| seq(e) > mark).cloned().collect())
    }

    /// The first record matching `predicate`, waited for up to `limit`.
    fn wait_event(&self, what: &str, limit: Duration, predicate: impl Fn(&Value) -> bool) -> Value {
        let end = Instant::now() + limit;
        loop {
            if let Some(found) =
                self.with_events(|events| events.iter().find(|e| predicate(e)).cloned())
            {
                return found;
            }
            assert!(Instant::now() < end, "no {what} within {limit:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn count(&self, predicate: impl Fn(&Value) -> bool) -> usize {
        self.with_events(|events| events.iter().filter(|e| predicate(e)).count())
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if self.keep_dir {
            return;
        }
        if std::env::var_os("MQTTIUMD_LIMITS_KEEP").is_none() {
            let _ = std::fs::remove_dir_all(&self.dir);
        } else {
            eprintln!("kept {}", self.dir.display());
        }
    }
}

fn kind(event: &Value) -> &str {
    event["kind"].as_str().unwrap_or("")
}

fn seq(event: &Value) -> u64 {
    match &event["seq"] {
        Value::Number(n) => n.as_u64().unwrap_or(0),
        Value::String(s) => s.parse().unwrap_or(0),
        _ => 0,
    }
}

fn detail<'a>(event: &'a Value, name: &str) -> &'a Value {
    &event["details"][name]
}

fn number(value: &Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

// -- Encoding ---------------------------------------------------------------

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
}

fn field(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value);
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

fn properties(props: &[u8], out: &mut Vec<u8>) {
    varint(props.len(), out);
    out.extend_from_slice(props);
}

/// A Will: its topic, payload, and whether it is retained. QoS 1, the
/// only Will QoS the product admits.
#[derive(Clone)]
struct Will {
    topic: String,
    payload: Vec<u8>,
    retain: bool,
}

/// An MQTT 5 CONNECT with Keep Alive 0.
fn connect(client_id: &str, clean_start: bool, expiry: u32, will: Option<&Will>) -> Vec<u8> {
    connect_with(0, client_id, clean_start, expiry, will)
}

fn connect_with(
    keep_alive: u16,
    client_id: &str,
    clean_start: bool,
    expiry: u32,
    will: Option<&Will>,
) -> Vec<u8> {
    let mut flags = if clean_start { 0x02 } else { 0 };
    if let Some(will) = will {
        flags |= 0x04 | 0x08;
        if will.retain {
            flags |= 0x20;
        }
    }
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.push(5);
    body.push(flags);
    body.extend_from_slice(&keep_alive.to_be_bytes());
    let mut props = Vec::new();
    if expiry != 0 {
        props.push(0x11);
        props.extend_from_slice(&expiry.to_be_bytes());
    }
    properties(&props, &mut body);
    field(client_id.as_bytes(), &mut body);
    if let Some(will) = will {
        properties(&[], &mut body);
        field(will.topic.as_bytes(), &mut body);
        field(&will.payload, &mut body);
    }
    packet(0x10, &body)
}

fn subscribe(id: u16, filters: &[(&str, u8)]) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    properties(&[], &mut body);
    for (filter, options) in filters {
        field(filter.as_bytes(), &mut body);
        body.push(*options);
    }
    packet(0x82, &body)
}

fn unsubscribe(id: u16, filters: &[&str]) -> Vec<u8> {
    let mut body = id.to_be_bytes().to_vec();
    properties(&[], &mut body);
    for filter in filters {
        field(filter.as_bytes(), &mut body);
    }
    packet(0xa2, &body)
}

/// A PUBLISH; `id` is ignored at QoS 0; `expiry` is a Message Expiry
/// Interval in seconds.
fn publish(
    topic: &str,
    qos: u8,
    retain: bool,
    id: u16,
    expiry: Option<u32>,
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    field(topic.as_bytes(), &mut body);
    if qos > 0 {
        body.extend_from_slice(&id.to_be_bytes());
    }
    let mut props = Vec::new();
    if let Some(seconds) = expiry {
        props.push(0x02);
        props.extend_from_slice(&seconds.to_be_bytes());
    }
    properties(&props, &mut body);
    body.extend_from_slice(payload);
    packet(0x30 | (qos << 1) | u8::from(retain), &body)
}

const PINGREQ: [u8; 2] = [0xc0, 0];
const DISCONNECT: [u8; 2] = [0xe0, 0];

// -- Decoding ---------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Read1 {
    Packet(u8, Vec<u8>),
    /// End of stream or a reset.
    Closed,
    /// Nothing within the time given.
    Silent,
}

/// A received PUBLISH.
#[derive(Debug, Clone)]
struct Message {
    topic: String,
    qos: u8,
    retain: bool,
    id: u16,
    payload: Vec<u8>,
}

fn message(first: u8, body: &[u8]) -> Message {
    assert_eq!(first >> 4, 3, "not a PUBLISH: {first:02x}");
    let qos = (first >> 1) & 3;
    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic = String::from_utf8(body[2..2 + length].to_vec()).unwrap();
    let mut at = 2 + length;
    let mut id = 0;
    if qos > 0 {
        id = u16::from_be_bytes([body[at], body[at + 1]]);
        at += 2;
    }
    let (props, used) = read_varint(&body[at..]);
    at += used + props;
    Message {
        topic,
        qos,
        retain: first & 1 == 1,
        id,
        payload: body[at..].to_vec(),
    }
}

fn read_varint(bytes: &[u8]) -> (usize, usize) {
    let (mut value, mut shift) = (0usize, 0);
    for (index, byte) in bytes.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            return (value, index + 1);
        }
    }
    panic!("truncated variable integer");
}

/// The reason code of an acknowledgement body (packet identifier first):
/// success when it is absent.
fn ack_reason(body: &[u8]) -> u8 {
    body.get(2).copied().unwrap_or(0)
}

/// A PUBACK reason with No matching subscribers (0x10), a success, read
/// as Success (0x00): the tests tell acceptance from refusal.
fn accepted(reason: u8) -> u8 {
    if reason == 0x10 { 0 } else { reason }
}

// -- The client -------------------------------------------------------------

struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    name: String,
}

impl Client {
    fn open(addr: SocketAddr, name: &str) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        stream.set_nodelay(true).unwrap();
        let writer = stream.try_clone().unwrap();
        Self {
            reader: BufReader::new(stream),
            writer,
            name: name.to_owned(),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        let _ = self.writer.write_all(bytes);
    }

    /// The next frame within `limit`.
    fn read_within(&mut self, limit: Duration) -> Read1 {
        self.reader.get_ref().set_read_timeout(Some(limit)).unwrap();
        let mut first = [0u8; 1];
        loop {
            match self.reader.read(&mut first) {
                Ok(0) => return Read1::Closed,
                Ok(_) => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    return Read1::Silent;
                }
                Err(e) => {
                    eprintln!("{}: read error {e}", self.name);
                    return Read1::Closed;
                }
            }
        }
        // The rest of a frame that began is waited for generously.
        self.reader
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let mut byte = [0u8; 1];
            if self.reader.read_exact(&mut byte).is_err() {
                return Read1::Closed;
            }
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; length];
        if self.reader.read_exact(&mut body).is_err() {
            return Read1::Closed;
        }
        Read1::Packet(first[0], body)
    }

    /// The next frame, which must come within 30 s.
    fn read(&mut self) -> (u8, Vec<u8>) {
        match self.read_within(Duration::from_secs(30)) {
            Read1::Packet(first, body) => (first, body),
            other => panic!("{}: expected a frame, read {other:?}", self.name),
        }
    }

    /// The next frame, which must be of `kind` (high nibble).
    fn expect(&mut self, kind: u8) -> Vec<u8> {
        let (first, body) = self.read();
        assert_eq!(
            first >> 4,
            kind >> 4,
            "{}: expected {kind:02x}, read {first:02x} {body:02x?}",
            self.name
        );
        body
    }

    /// CONNECT, and its CONNACK: (session present, reason code).
    fn connect(&mut self, packet: &[u8]) -> (bool, u8) {
        self.send(packet);
        let body = self.expect(0x20);
        (body[0] & 1 == 1, body[1])
    }

    /// Opens a connection and connects; the CONNACK must be a success.
    fn session(addr: SocketAddr, client_id: &str, clean_start: bool, expiry: u32) -> (Self, bool) {
        let mut client = Self::open(addr, client_id);
        let (present, reason) = client.connect(&connect(client_id, clean_start, expiry, None));
        assert_eq!(reason, 0, "{client_id}: CONNACK reason");
        (client, present)
    }

    fn subscribe(&mut self, id: u16, filters: &[(&str, u8)]) -> Vec<u8> {
        self.send(&subscribe(id, filters));
        let body = self.expect(0x90);
        assert_eq!(
            &body[..2],
            &id.to_be_bytes(),
            "{}: SUBACK identifier",
            self.name
        );
        let (props, used) = read_varint(&body[2..]);
        body[2 + used + props..].to_vec()
    }

    fn unsubscribe(&mut self, id: u16, filters: &[&str]) -> Vec<u8> {
        self.send(&unsubscribe(id, filters));
        let body = self.expect(0xb0);
        let (props, used) = read_varint(&body[2..]);
        body[2 + used + props..].to_vec()
    }

    /// A QoS 1 PUBLISH and the reason code of its PUBACK.
    fn publish1(
        &mut self,
        topic: &str,
        retain: bool,
        id: u16,
        expiry: Option<u32>,
        payload: &[u8],
    ) -> u8 {
        self.send(&publish(topic, 1, retain, id, expiry, payload));
        let body = self.expect(0x40);
        assert_eq!(
            &body[..2],
            &id.to_be_bytes(),
            "{}: PUBACK identifier",
            self.name
        );
        accepted(ack_reason(&body))
    }

    /// QoS 1 PUBLISHes of `payloads` on `topic`, eight in flight (fewer than
    /// the broker's Receive Maximum): the reason code of each PUBACK, in order.
    fn publish1_many(
        &mut self,
        topic: &str,
        retain: bool,
        expiry: Option<u32>,
        payloads: &[Vec<u8>],
    ) -> Vec<u8> {
        let items: Vec<(String, Vec<u8>)> = payloads
            .iter()
            .map(|payload| (topic.to_owned(), payload.clone()))
            .collect();
        self.publish1_each(&items, retain, expiry)
    }

    /// QoS 1 PUBLISHes of `(topic, payload)` items, eight in flight: the
    /// reason code of each PUBACK, in order.
    fn publish1_each(
        &mut self,
        items: &[(String, Vec<u8>)],
        retain: bool,
        expiry: Option<u32>,
    ) -> Vec<u8> {
        let mut reasons = Vec::with_capacity(items.len());
        for chunk in items.chunks(8) {
            let mut bytes = Vec::new();
            for (offset, (topic, payload)) in chunk.iter().enumerate() {
                let id = u16::try_from(offset + 1).unwrap();
                bytes.extend(publish(topic, 1, retain, id, expiry, payload));
            }
            self.send(&bytes);
            for offset in 0..chunk.len() {
                let body = self.expect(0x40);
                assert_eq!(
                    usize::from(u16::from_be_bytes([body[0], body[1]])),
                    offset + 1,
                    "{}: PUBACK order",
                    self.name
                );
                reasons.push(accepted(ack_reason(&body)));
            }
        }
        reasons
    }

    /// A PINGREQ answered: the connection is served.
    fn ping(&mut self) {
        self.send(&PINGREQ);
        let body = self.expect(0xd0);
        assert!(body.is_empty());
    }

    /// The next PUBLISH, acknowledged when it is QoS 1.
    fn next_message(&mut self) -> Message {
        let (first, body) = self.read();
        let value = message(first, &body);
        if value.qos == 1 {
            self.send(&packet(0x40, &value.id.to_be_bytes()));
        }
        value
    }

    /// Nothing arrives within `limit`.
    fn silent_for(&mut self, limit: Duration) {
        let read = self.read_within(limit);
        assert_eq!(read, Read1::Silent, "{}: expected silence", self.name);
    }

    fn disconnect(mut self) {
        self.send(&DISCONNECT);
        let read = self.read_within(Duration::from_secs(10));
        assert_eq!(read, Read1::Closed, "{}: close after DISCONNECT", self.name);
    }
}

/// Concurrent connections that store sessions. Session lifecycle
/// operations run one at a time: with 32 CONNECTs waiting at once, some
/// outlived the 3-second CONNECT deadline on the reference machine.
const MAKERS: usize = 8;

/// The phases that drive a broker to a limit with thousands of sessions or
/// retained values take this turn: they run one at a time across the
/// file's tests, which otherwise share the machine's cores and disk with
/// three other fills. Each fill then runs at the pace it has alone.
static FILL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn fill_turn() -> std::sync::MutexGuard<'static, ()> {
    FILL.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A phase of connections that only brings the broker to a state (the
/// sessions a test needs, or each one's single delivery), in the fill's
/// turn. A CONNECT the broker closes without a CONNACK is made again:
/// session lifecycle operations run one at a time, each with a durable
/// commit, and a CONNECT queued behind them on a loaded machine outlives
/// its 3-second deadline (`connect_deadline`, the product's documented
/// close), which says nothing about the limit under test. `end` requires
/// that every CONNECT made again answers exactly one `connect_deadline`
/// close of this phase: any other close still fails the test. Likewise a
/// CONNECT answered Server busy at that deadline while it waited for its
/// Will lookup or its unplanned open (`connect_busy`, stage `will_lookup`
/// or `open_queued`) is made again, counted apart: `end` requires one such
/// record of this phase for each.
struct Setup<'a> {
    broker: &'a Broker,
    /// CONNECTs closed without a CONNACK, and made again.
    again: std::sync::atomic::AtomicUsize,
    /// CONNECTs answered busy at their deadline, and made again.
    busy: std::sync::atomic::AtomicUsize,
    /// `connect_deadline` closes before the phase.
    deadlines: usize,
    /// Busy answers at the deadline (`deadline_busy`) before the phase.
    busies: usize,
    _turn: std::sync::MutexGuard<'static, ()>,
}

fn connect_deadline(event: &Value) -> bool {
    kind(event) == "connection_closed" && detail(event, "code") == "connect_deadline"
}

/// A busy answer at the CONNECT deadline to a CONNECT that waited for its
/// Will lookup or its unplanned open.
fn deadline_busy(event: &Value) -> bool {
    kind(event) == "connect_busy"
        && matches!(
            detail(event, "stage").as_str(),
            Some("will_lookup" | "open_queued")
        )
}

impl<'a> Setup<'a> {
    fn begin(broker: &'a Broker) -> Self {
        let turn = fill_turn();
        Self {
            broker,
            again: std::sync::atomic::AtomicUsize::new(0),
            busy: std::sync::atomic::AtomicUsize::new(0),
            deadlines: broker.count(connect_deadline),
            busies: broker.count(deadline_busy),
            _turn: turn,
        }
    }

    /// `Client::session`: the CONNACK must be a success.
    fn session(&self, client_id: &str, clean_start: bool, expiry: u32) -> (Client, bool) {
        let packet = connect(client_id, clean_start, expiry, None);
        loop {
            let mut client = Client::open(self.broker.addr, client_id);
            client.send(&packet);
            match client.read_within(Duration::from_secs(30)) {
                Read1::Packet(first, body) if first >> 4 == 2 && body[1] == 0x89 => {
                    self.busy.fetch_add(1, Ordering::Relaxed);
                }
                Read1::Packet(first, body) if first >> 4 == 2 => {
                    assert_eq!(body[1], 0, "{client_id}: CONNACK reason");
                    return (client, body[0] & 1 == 1);
                }
                Read1::Closed => self.made_again(),
                other => panic!("{client_id}: expected a CONNACK, read {other:?}"),
            }
        }
    }

    /// A CONNECT closed without a CONNACK, made again.
    fn made_again(&self) {
        self.again.fetch_add(1, Ordering::Relaxed);
    }

    /// Stores a session `client_id` that holds `filters` (QoS 1) and is
    /// left offline with an infinite expiry.
    fn offline_subscriber(&self, client_id: &str, filters: &[(&str, u8)]) {
        let (mut client, present) = self.session(client_id, true, KEEP);
        assert!(!present);
        if !filters.is_empty() {
            let codes = client.subscribe(1, filters);
            assert!(
                codes.iter().all(|&c| c < 0x80),
                "{client_id}: SUBACK {codes:02x?}"
            );
        }
        client.disconnect();
    }

    /// Every CONNECT made again answers one `connect_deadline` close, or
    /// one busy answer at the deadline.
    fn end(self) {
        let again = self.again.load(Ordering::Relaxed);
        let busy = self.busy.load(Ordering::Relaxed);
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            let closed = self.broker.count(connect_deadline) - self.deadlines;
            let answered = self.broker.count(deadline_busy) - self.busies;
            if closed == again && answered == busy {
                if again > 0 || busy > 0 {
                    eprintln!(
                        "set-up: {again} CONNECTs closed at their deadline, {busy} answered busy \
                         there, made again"
                    );
                }
                return;
            }
            assert!(
                Instant::now() < end,
                "{again} set-up CONNECTs closed without a CONNACK, {closed} closed at the CONNECT \
                 deadline; {busy} answered busy, {answered} busy at the deadline"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

/// Runs `make(index)` for each index of `range` on `makers` threads.
fn parallel(range: std::ops::Range<usize>, makers: usize, make: impl Fn(usize) + Sync) {
    std::thread::scope(|scope| {
        for maker in 0..makers {
            let make = &make;
            let range = range.clone();
            scope.spawn(move || {
                for index in (range.start + maker..range.end).step_by(makers) {
                    make(index);
                }
            });
        }
    });
}

/// What `make` returns for each index under `count`, in that order.
fn made<T: Send>(count: usize, makers: usize, make: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let made = std::sync::Mutex::new(std::collections::BTreeMap::new());
    parallel(0..count, makers, |index| {
        let one = make(index);
        made.lock().unwrap().insert(index, one);
    });
    made.into_inner().unwrap().into_values().collect()
}

fn payloads(prefix: &str, count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| format!("{prefix}:{i}").into_bytes())
        .collect()
}

fn elapsed(start: Instant, what: &str) {
    eprintln!("{what}: {:.1} s", start.elapsed().as_secs_f64());
}

// -- The announced limits -----------------------------------------------------

/// The limits the executable announces in its readiness record are the
/// production constants these tests drive to (a build with `test-hooks`
/// and one without share them, except the connection limit, given here).
#[test]
fn the_announced_limits_are_the_production_constants() {
    let broker = Broker::with_sessions();
    let ready = broker.ready();
    let expect = |name: &str, value: usize| {
        assert_eq!(
            number(&ready[name]),
            Some(value as u64),
            "ready.{name} in {ready}"
        );
    };
    expect("max_sessions", SESSIONS);
    expect("receipt_slots", RECEIPT_SLOTS);
    expect("retained_topics", 100_000);
    expect("max_targets", 5 * SESSIONS);
    expect("output_slots", OUTPUT_SLOTS);
    expect("max_connections", CONNECTIONS);
}

/// The limits a configuration lowers, each at its last unit and one past it,
/// in every storage mode.
fn small(lines: &str, check: impl Fn(&Broker)) {
    for extra in [
        &["--storage-mode", "durable"][..],
        &["--storage-mode", "log"],
        &["--storage-mode", "volatile"],
    ] {
        eprintln!("{extra:?}");
        check(&Broker::configured(lines, extra));
    }
}

/// What `attempt` answers once the place it needs, just left, is free.
fn once_free<T>(mut attempt: impl FnMut() -> Option<T>) -> T {
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(Instant::now() < end, "the place left is not free");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A client that sends at once many more messages at QoS 1 than its Receive
/// Maximum is not closed: each waits for a place, and is answered in order.
#[test]
fn messages_at_qos_1_past_the_receive_maximum_wait_for_a_place() {
    small("max_inflight_messages 3\n", |broker| {
        let mut client = Client::open(broker.addr, "sender");
        client.send(&connect("sender", true, KEEP, None));
        assert_eq!(client.expect(0x20)[1], 0);
        let burst: Vec<u8> = (1..=300)
            .flat_map(|id| publish("to/nobody", 1, false, id, None, b"burst"))
            .collect();
        client.send(&burst);
        for id in 1..=300_u16 {
            assert_eq!(client.expect(0x40)[..2], id.to_be_bytes());
        }
        client.disconnect();
    });
}

/// `max_inflight_messages`, under and over its default: the CONNACK announces
/// it, a client opens as many exchanges at QoS 2, and one more is refused; the
/// session keeps those it opened, and ends them on its next connection.
#[test]
fn the_window_of_a_client_follows_max_inflight_messages() {
    for window in [3_u16, 40] {
        small(&format!("max_inflight_messages {window}\n"), |broker| {
            let mut client = Client::open(broker.addr, "sender");
            client.send(&connect("sender", true, KEEP, None));
            let [high, low] = window.to_be_bytes();
            let connack = client.expect(0x20);
            assert_eq!(connack[1], 0, "{connack:02x?}");
            assert_eq!(connack[3..6], [0x21, high, low], "{connack:02x?}");
            for id in 1..=window {
                client.send(&publish("to/nobody", 2, false, id, None, b"held"));
                assert_eq!(client.expect(0x50)[..2], id.to_be_bytes());
            }
            client.send(&publish("to/nobody", 2, false, window + 1, None, b"over"));
            assert_eq!(client.expect(0xe0)[0], 0x93);

            let (mut client, present) = Client::session(broker.addr, "sender", false, KEEP);
            assert!(present);
            for id in 1..=window {
                let [high, low] = id.to_be_bytes();
                client.send(&[0x62, 2, high, low]);
                assert_eq!(client.expect(0x70)[..2], id.to_be_bytes());
            }
            client.disconnect();
        });
    }
}

/// `global_max_clients` 4: two stored sessions and two connected ones; the
/// next ClientID is refused, the four known ones are served, and a session
/// that ends leaves its place. As many connections as sessions are served.
#[test]
fn a_small_limit_of_sessions() {
    small("global_max_clients 4\n", |broker| {
        let addr = broker.addr;
        let ready = broker.ready();
        assert_eq!(number(&ready["max_sessions"]), Some(4));
        assert_eq!(number(&ready["max_connections"]), Some(4));
        Client::session(addr, "away", true, KEEP).0.disconnect();
        Client::session(addr, "stored", true, KEEP).0.disconnect();
        let (first, _) = Client::session(addr, "first", true, 0);
        let (mut second, _) = Client::session(addr, "second", true, 0);
        refused(addr, "fifth", None, QUOTA_EXCEEDED);
        let (mut stored, present) = Client::session(addr, "stored", false, KEEP);
        assert!(present);
        assert_eq!(stored.subscribe(1, &[("to/stored", 1)]), vec![1]);
        assert_eq!(second.publish1("to/stored", false, 1, None, b"served"), 0);
        assert_eq!(stored.next_message().payload, b"served");
        stored.disconnect();
        first.disconnect();
        let fifth = once_free(|| {
            let (_, reason, client) = try_session(addr, "fifth", 0, None);
            (reason == 0).then_some(client)
        });
        fifth.disconnect();
    });
}

/// `mqttiumd_max_subscriptions` 3 and `mqttiumd_max_subscriptions_per_client`
/// 2: one more than a client may hold is refused, then one more than the
/// broker may hold; a subscription made again takes no place, and one given
/// up leaves its place.
#[test]
fn small_limits_of_subscriptions() {
    let lines = "mqttiumd_max_subscriptions 3\nmqttiumd_max_subscriptions_per_client 2\n";
    small(lines, |broker| {
        let addr = broker.addr;
        assert_eq!(number(&broker.ready()["max_subscriptions"]), Some(3));
        let (mut one, _) = Client::session(addr, "one", true, 0);
        assert_eq!(one.subscribe(1, &[("a", 1), ("b", 1)]), vec![1, 1]);
        assert_eq!(one.subscribe(2, &[("c", 1)]), vec![QUOTA_EXCEEDED]);
        assert_eq!(one.subscribe(3, &[("b", 0)]), vec![0]);
        // One packet is worth as many filters as a client may have, those that
        // repeat another too: the last one is refused, so "a" keeps QoS 1. Each
        // filter has its code (MQTT-3.8.4-6), which may say that the
        // subscription failed (MQTT-3.8.4-7).
        let repeated = one.subscribe(5, &[("b", 0), ("a", 1), ("a", 0)]);
        assert_eq!(repeated, vec![0, 1, QUOTA_EXCEEDED]);
        let (mut two, _) = Client::session(addr, "two", true, 0);
        assert_eq!(two.subscribe(1, &[("a", 1)]), vec![1]);
        assert_eq!(two.subscribe(2, &[("b", 1)]), vec![QUOTA_EXCEEDED]);
        assert_eq!(one.unsubscribe(4, &["b"]), vec![0]);
        assert_eq!(two.subscribe(3, &[("b", 1)]), vec![1]);
        // MQTT 3.1.1 has one code for it (MQTT-3.8.4-5).
        assert_eq!(two.unsubscribe(4, &["a", "b"]), vec![0, 0]);
        let mut old = Client::open(addr, "old");
        old.send(&packet(0x10, b"\0\x04MQTT\x04\x02\0\0\0\x03old"));
        assert_eq!(old.expect(0x20), [0, 0]);
        old.send(&packet(0x82, b"\0\x01\0\x01a\x01\0\x01a\0\0\x01a\x02"));
        assert_eq!(old.expect(0x90), [0, 1, 1, 0, 0x80]);
        old.disconnect();
        one.disconnect();
        two.disconnect();
    });
}

/// `mqttiumd_max_stored_messages` 16: 14 messages are stored, an eighth of
/// the places being for the Wills; the next is refused until a receiver takes
/// its own.
#[test]
fn a_small_limit_of_stored_messages() {
    small("mqttiumd_max_stored_messages 16\n", |broker| {
        let addr = broker.addr;
        let (mut away, _) = Client::session(addr, "away", true, KEEP);
        assert_eq!(away.subscribe(1, &[("held", 1)]), vec![1]);
        away.disconnect();
        let (mut source, _) = Client::session(addr, "source", true, 0);
        let held = source.publish1_many("held", false, None, &payloads("held", 14));
        assert!(held.iter().all(|&reason| reason == 0), "{held:02x?}");
        assert_eq!(
            source.publish1("held", false, 1, None, b"over"),
            QUOTA_EXCEEDED
        );
        let (mut away, present) = Client::session(addr, "away", false, KEEP);
        assert!(present);
        for index in 0..14 {
            assert_eq!(
                away.next_message().payload,
                format!("held:{index}").into_bytes()
            );
        }
        once_free(|| (source.publish1("held", false, 1, None, b"room") == 0).then_some(()));
        assert_eq!(away.next_message().payload, b"room");
    });
}

/// The limit lowered to what the store holds, every message sent once and not
/// acknowledged: the table of the broker holds them all when it starts again,
/// and their session still gets them, though no place is free.
#[test]
fn a_store_as_full_as_its_limit_is_delivered() {
    for mode in ["durable", "log"] {
        eprintln!("{mode}");
        let extra = ["--storage-mode", mode];
        let broker = Broker::configured("mqttiumd_max_stored_messages 32\n", &extra);
        let (mut away, _) = Client::session(broker.addr, "away", true, KEEP);
        assert_eq!(away.subscribe(1, &[("held", 1)]), [1]);
        let (mut source, _) = Client::session(broker.addr, "source", true, 0);
        let held = source.publish1_many("held", false, None, &payloads("held", 28));
        assert!(held.iter().all(|&reason| reason == 0), "{held:02x?}");
        for index in 0..28 {
            let (first, body) = away.read();
            let expected = format!("held:{index}").into_bytes();
            assert_eq!(message(first, &body).payload, expected);
        }

        broker.configure("mqttiumd_max_stored_messages 28\n");
        let broker = broker.restart();
        let (mut away, present) = Client::session(broker.addr, "away", false, KEEP);
        assert!(present);
        for index in 0..28 {
            let expected = format!("held:{index}").into_bytes();
            assert_eq!(away.next_message().payload, expected);
        }
    }
}

/// The messages that clients never acknowledge take nothing from the others.
/// Sixteen clients allowed, whose QoS 2 publications may take 128 exchanges,
/// and as many messages sent and not acknowledged: the other clients still
/// receive and publish at QoS 1 and 2, then too when the silent ones left with
/// their sessions kept, and after a start.
#[test]
fn messages_never_acknowledged_take_nothing_from_the_others() {
    const SILENT: usize = 8;
    const EACH: usize = 16;
    for extra in [
        &["--storage-mode", "durable"][..],
        &["--storage-mode", "log"],
        &["--storage-mode", "volatile", "--snapshot-interval", "3600"],
    ] {
        eprintln!("{extra:?}");
        let broker = Broker::configured("global_max_clients 16\n", extra);
        let (mut source, _) = Client::session(broker.addr, "source", true, 0);
        let silent: Vec<_> = (0..SILENT)
            .map(|index| {
                let name = format!("silent-{index}");
                let (mut client, _) = Client::session(broker.addr, &name, true, KEEP);
                assert_eq!(client.subscribe(1, &[(name.as_str(), 1)]), [1]);
                let held = source.publish1_many(&name, false, None, &payloads("held", EACH));
                assert!(held.iter().all(|&reason| reason == 0), "{held:02x?}");
                for _ in 0..EACH {
                    client.expect(0x30);
                }
                client
            })
            .collect();
        others_are_served(broker.addr);
        silent.into_iter().for_each(Client::disconnect);
        others_are_served(broker.addr);
        source.disconnect();
        let broker = broker.stop_and_start();
        others_are_served(broker.addr);
        let (mut back, present) = Client::session(broker.addr, "silent-0", false, KEEP);
        assert!(present);
        for index in 0..EACH {
            let expected = format!("held:{index}").into_bytes();
            assert_eq!(back.next_message().payload, expected);
        }
    }
}

/// A client receives at QoS 1 and 2 what another publishes at each.
fn others_are_served(addr: SocketAddr) {
    let (mut target, _) = Client::session(addr, "target", true, 0);
    assert_eq!(target.subscribe(1, &[("one", 1), ("two", 2)]), [1, 2]);
    let (mut publisher, _) = Client::session(addr, "publisher", true, 0);
    assert_eq!(publisher.publish1("one", false, 1, None, b"at 1"), 0);
    assert_eq!(target.next_message().payload, b"at 1");
    publisher.send(&publish("two", 2, false, 2, None, b"at 2"));
    assert_eq!(accepted(ack_reason(&publisher.expect(0x50))), 0);
    publisher.send(&packet(0x62, &2u16.to_be_bytes()));
    publisher.expect(0x70);
    let (first, body) = target.read();
    let received = message(first, &body);
    assert_eq!((received.qos, &received.payload[..]), (2, &b"at 2"[..]));
    target.send(&packet(0x50, &received.id.to_be_bytes()));
    let released = target.expect(0x60);
    assert_eq!(&released[..2], &received.id.to_be_bytes());
    target.send(&packet(0x70, &received.id.to_be_bytes()));
    target.ping();
    target.disconnect();
    publisher.disconnect();
}

/// `mqttiumd_max_retained_messages` 2: a third topic is refused, a held one
/// is replaced, and one cleared leaves its place.
#[test]
fn a_small_limit_of_retained_messages() {
    small("mqttiumd_max_retained_messages 2\n", |broker| {
        let addr = broker.addr;
        assert_eq!(number(&broker.ready()["retained_topics"]), Some(2));
        let (mut source, _) = Client::session(addr, "source", true, 0);
        assert_eq!(source.publish1("r/1", true, 1, None, b"one"), 0);
        assert_eq!(source.publish1("r/2", true, 2, None, b"two"), 0);
        assert_eq!(
            source.publish1("r/3", true, 3, None, b"three"),
            QUOTA_EXCEEDED
        );
        assert_eq!(source.publish1("r/2", true, 4, None, b"again"), 0);
        assert_eq!(source.publish1("r/1", true, 5, None, b""), 0);
        assert_eq!(source.publish1("r/3", true, 6, None, b"three"), 0);
        let (mut reader, _) = Client::session(addr, "reader", true, 0);
        assert_eq!(reader.subscribe(1, &[("r/#", 0)]), vec![0]);
        let mut read = [reader.next_message(), reader.next_message()].map(|m| m.payload);
        read.sort();
        assert_eq!(read, [b"again".to_vec(), b"three".to_vec()]);
    });
}

/// `mqttiumd_max_wills` 1: a second client with a Will is refused for the
/// quota, one without is served, and the first one's end leaves its place.
#[test]
fn a_small_limit_of_wills() {
    small("mqttiumd_max_wills 1\n", |broker| {
        let addr = broker.addr;
        let will = Will {
            topic: "gone".into(),
            payload: b"will".to_vec(),
            retain: false,
        };
        let (_, reason, first) = try_session(addr, "first", 0, Some(&will));
        assert_eq!(reason, 0);
        refused(addr, "second", Some(&will), QUOTA_EXCEEDED);
        Client::session(addr, "without", true, 0).0.disconnect();
        first.disconnect();
        let second = once_free(|| {
            let (_, reason, client) = try_session(addr, "second", 0, Some(&will));
            (reason == 0).then_some(client)
        });
        second.disconnect();
    });
}

/// A ClientID and a Will payload of 65,535 bytes, the longest a CONNECT
/// carries, under `mqttiumd_max_client_id_bytes` 65535: the Will is published
/// whole, and the session is found again. A later run under the default bound
/// opens the store that holds it and refuses its client alone; the session
/// waits for the setting.
#[test]
fn the_longest_client_id_and_will_are_served() {
    let id = "c".repeat(65_535);
    let will = Will {
        topic: "gone".into(),
        payload: vec![b'w'; 65_535],
        retain: false,
    };
    for mode in ["durable", "log", "volatile"] {
        let what = mode.to_owned();
        let longest = "mqttiumd_max_client_id_bytes 65535\n";
        let options = ["--storage-mode", mode];
        let mut broker = Broker::configured(longest, &options);
        assert_eq!(number(&broker.ready()["max_client_id_bytes"]), Some(65_535));
        let (mut witness, _) = Client::session(broker.addr, "witness", true, 0);
        assert_eq!(witness.subscribe(1, &[("gone", 1)]), [1]);
        let (_, reason, client) = try_session(broker.addr, &id, KEEP, Some(&will));
        assert_eq!(reason, 0, "{what}");
        drop_transport(client);
        assert!(witness.next_message().payload == will.payload, "{what}");
        if mode != "volatile" {
            for lines in ["", longest] {
                broker.configure(lines);
                broker = broker.restart();
                if lines.is_empty() {
                    refused(broker.addr, &id, None, 0x85);
                    Client::session(broker.addr, &id[..1_024], true, 0);
                }
            }
        }
        let (_, present) = Client::session(broker.addr, &id, false, KEEP);
        assert!(present, "{what}");
    }
}

/// Topics and filters of 65,535 bytes, the longest, under
/// `mqttiumd_max_topic_bytes` 65535: eight filters in one SUBSCRIBE, a
/// PUBLISH with the longest payload too, a Will, a retained message and one
/// kept for an absent client. A later run under the default bound delivers
/// what is stored, takes the UNSUBSCRIBE of the filters it holds, and refuses
/// one byte more than 1,024 in a SUBSCRIBE (its neighbour is granted), in a
/// PUBLISH and in a Will.
#[test]
fn the_longest_topics_are_served() {
    let filters: Vec<String> = (0..8)
        .map(|n| {
            let end = if n % 2 == 0 { "/#" } else { "ff" };
            format!("{n}/{}{end}", "f".repeat(65_531))
        })
        .collect();
    let requests: Vec<(&str, u8)> = filters.iter().map(|filter| (filter.as_str(), 1)).collect();
    let names: Vec<&str> = filters.iter().map(String::as_str).collect();
    let (parent, exact) = (names[0].strip_suffix("/#").unwrap(), names[1]);
    let payload = vec![b'p'; 1_048_576];
    let will = |topic: &str| Will {
        topic: topic.into(),
        payload: b"gone".to_vec(),
        retain: false,
    };
    let over = "g".repeat(1_025);
    for mode in ["durable", "log", "volatile"] {
        let what = mode.to_owned();
        let options = ["--storage-mode", mode];
        let broker = Broker::configured("mqttiumd_max_topic_bytes 65535\n", &options);
        assert_eq!(number(&broker.ready()["max_topic_bytes"]), Some(65_535));
        let (mut keeper, _) = Client::session(broker.addr, "keeper", true, KEEP);
        assert_eq!(keeper.subscribe(1, &requests), [1; 8], "{what}");

        // MQTT 3.1.1, to whose client no packet size is announced.
        let mut legacy = Client::open(broker.addr, "legacy");
        legacy.send(&packet(0x10, b"\0\x04MQTT\x04\x02\0\0\0\x06legacy"));
        assert_eq!(legacy.expect(0x20), [0, 0], "{what}");
        let mut longest = Vec::new();
        field(exact.as_bytes(), &mut longest);
        longest.extend_from_slice(&[0, 1]);
        longest.extend_from_slice(&payload);
        legacy.send(&packet(0x33, &longest));
        assert_eq!(legacy.expect(0x40), [0, 1], "{what}");
        let got = keeper.next_message();
        assert!(got.topic == exact && got.payload == payload, "{what}");

        let (_, reason, client) = try_session(broker.addr, "willed", 0, Some(&will(parent)));
        assert_eq!(reason, 0, "{what}");
        drop_transport(client);
        let got = keeper.next_message();
        assert!(got.topic == parent && got.payload == b"gone", "{what}");

        if mode == "volatile" {
            assert_eq!(keeper.unsubscribe(2, &names), [0; 8], "{what}");
            continue;
        }
        drop_transport(keeper);
        let (mut publisher, _) = Client::session(broker.addr, "publisher", true, 0);
        assert_eq!(publisher.publish1(parent, false, 1, None, b"kept"), 0);

        broker.configure("");
        let broker = broker.restart();
        let (mut keeper, present) = Client::session(broker.addr, "keeper", false, KEEP);
        assert!(present, "{what}");
        let got = keeper.next_message();
        assert!(got.topic == parent && got.payload == b"kept", "{what}");
        let mixed = [(over.as_str(), 1), ("1/#", 1)];
        assert_eq!(keeper.subscribe(3, &mixed), [QUOTA_EXCEEDED, 1], "{what}");
        let got = keeper.next_message();
        assert!(got.topic == exact && got.payload == payload, "{what}");
        assert!(got.retain, "{what}");
        assert_eq!(keeper.unsubscribe(4, &names), [0; 8], "{what}");
        assert_eq!(keeper.unsubscribe(5, &names), [0x11; 8], "{what}");

        let (mut publisher, _) = Client::session(broker.addr, "publisher", true, 0);
        publisher.send(&publish(&over, 0, false, 0, None, b"p"));
        assert_eq!(publisher.expect(0xe0)[0], 0x90, "{what}");
        refused(broker.addr, "willed", Some(&will(&over)), 0x90);
    }
}

/// `mqttiumd_transit_messages_limit` 12M: one message of 1 MiB reaches its
/// eight receivers, since its payload is counted once.
#[test]
fn a_message_to_many_counts_its_payload_once() {
    small("mqttiumd_transit_messages_limit 12M\n", |broker| {
        let mut receivers: Vec<Client> = (0..8)
            .map(|n| {
                let (mut client, _) = Client::session(broker.addr, &format!("r{n}"), true, 0);
                assert_eq!(client.subscribe(1, &[("big", 0)]), [0]);
                client
            })
            .collect();
        let (mut source, _) = Client::session(broker.addr, "source", true, 0);
        // The largest packet, but for a few bytes.
        let payload = vec![b'p'; (1 << 20) - 16];
        source.send(&publish("big", 0, false, 0, None, &payload));
        for receiver in &mut receivers {
            assert!(receiver.next_message().payload == payload);
        }
    });
}

/// 1 MiB for the stored messages on their way out, on the durable store:
/// `silent` sessions subscribed to `big`, away,
/// have `messages` each when `check` starts.
fn with_a_backlog(silent: usize, messages: &[Vec<u8>], check: impl Fn(&Broker, &mut Client)) {
    eprintln!("{silent} sessions");
    let lines = "mqttiumd_transit_messages_limit 3M\nmax_inflight_messages 4\n";
    let connections = CONNECTIONS.to_string();
    let mut extra = vec!["--storage-mode", "durable"];
    extra.extend(["--max-connections", &connections]);
    let broker = Broker::configured(lines, &extra);
    for n in 0..silent {
        let (mut client, _) = Client::session(broker.addr, &format!("away{n}"), true, KEEP);
        assert_eq!(client.subscribe(1, &[("big", 1)]), [1]);
        client.disconnect();
    }
    let (mut source, _) = Client::session(broker.addr, "source", true, 0);
    for (id, payload) in (1..).zip(messages) {
        source.send(&publish("big", 1, false, id, None, payload));
        assert_eq!(accepted(ack_reason(&source.expect(0x40))), 0);
    }
    check(&broker, &mut source);
}

/// Waits until `count` is `value`.
fn reaches(count: &AtomicU64, value: u64) {
    let end = Instant::now() + Duration::from_secs(60);
    while count.load(Ordering::Relaxed) < value {
        assert!(Instant::now() < end, "{count:?} of {value} after 60 s");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Clients that read and acknowledge nothing do not keep the others from their
/// messages, however many they are: a message holds no room once it is
/// written, nor while its client has no place for it. The messages have
/// different lengths, one above half of the room. Each client that
/// acknowledges at last has them all, in their order.
#[test]
fn clients_that_acknowledge_nothing_leave_the_room_to_the_others() {
    let messages: Vec<Vec<u8>> = (0..12u8)
        .map(|n| vec![n; [700 << 10, 100 << 10, 10, 300 << 10][usize::from(n) % 4]])
        .collect();
    for silent in [5, 50] {
        with_a_backlog(silent, &messages, |broker, source| {
            let (mut other, _) = Client::session(broker.addr, "other", true, 0);
            assert_eq!(other.subscribe(1, &[("small", 1)]), [1]);
            let (full, answered) = (AtomicU64::new(0), AtomicU64::new(0));
            std::thread::scope(|scope| {
                for n in 0..silent {
                    let (messages, full, answered) = (&messages, &full, &answered);
                    scope.spawn(move || {
                        let name = format!("away{n}");
                        let (mut client, present) =
                            Client::session(broker.addr, &name, false, KEEP);
                        assert!(present);
                        client.send(&PINGREQ);
                        let next = |client: &mut Client| loop {
                            let (first, body) = client.read();
                            if first != 0xd0 {
                                return message(first, &body);
                            }
                        };
                        let mut unacknowledged: Vec<Message> =
                            (0..4).map(|_| next(&mut client)).collect();
                        full.fetch_add(1, Ordering::Relaxed);
                        reaches(answered, 1);
                        for (place, payload) in messages.iter().enumerate() {
                            let got = unacknowledged.remove(0);
                            assert!(got.payload == *payload, "{name}: message {place}");
                            client.send(&packet(0x40, &got.id.to_be_bytes()));
                            if place + 4 < messages.len() {
                                unacknowledged.push(next(&mut client));
                            }
                        }
                    });
                }
                // The silent clients have what their window takes.
                reaches(&full, silent as u64);
                for n in 0..3u8 {
                    source.send(&publish("small", 1, false, 100, None, &[n]));
                    assert_eq!(accepted(ack_reason(&source.expect(0x40))), 0);
                    assert_eq!(other.next_message().payload, [n]);
                }
                answered.store(1, Ordering::Relaxed);
            });
        });
    }
}

/// How much the memory of `broker` grows, in MiB, while `readers` clients run
/// `read` at once.
fn growth(broker: &Broker, readers: usize, read: impl Fn(usize) + Sync) -> u64 {
    let anonymous = || {
        let path = format!("/proc/{}/status", broker.child.id());
        let status = std::fs::read_to_string(path).expect("the status of the broker");
        let line = status.lines().find_map(|l| l.strip_prefix("RssAnon:"));
        let kib = line.and_then(|l| l.split_whitespace().next());
        kib.and_then(|k| k.parse::<u64>().ok()).expect("RssAnon") >> 10
    };
    let before = anonymous();
    let mut peak = before;
    std::thread::scope(|scope| {
        let read = &read;
        let all: Vec<_> = (0..readers).map(|n| scope.spawn(move || read(n))).collect();
        while !all.iter().all(std::thread::ScopedJoinHandle::is_finished) {
            peak = peak.max(anonymous());
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    eprintln!("RssAnon: {before} MiB, then {peak} MiB at most");
    peak - before
}

/// The stored messages of many sessions that come back at once are read as
/// far as the limit has room for them, and so are the retained messages of
/// many new subscribers: 64 clients with 2 MiB each take a quarter of these
/// 128 MiB at most, the buffers of their connections included.
#[test]
fn many_clients_read_their_messages_within_the_limit() {
    const CLIENTS: usize = 64;
    let messages = vec![vec![b'm'; 256 << 10]; 8];
    {
        with_a_backlog(CLIENTS, &messages, |broker, source| {
            let took = growth(broker, CLIENTS, |n| {
                let name = format!("away{n}");
                let (mut client, present) = Client::session(broker.addr, &name, false, KEEP);
                assert!(present);
                for payload in &messages {
                    assert!(client.next_message().payload == *payload, "{name}");
                }
            });
            assert!(took <= 32, "sessions that come back: {took} MiB");

            for (id, payload) in (100..).zip(&messages) {
                let topic = format!("kept/{id}");
                source.send(&publish(&topic, 1, true, id, None, payload));
                assert_eq!(accepted(ack_reason(&source.expect(0x40))), 0);
            }
            let took = growth(broker, CLIENTS, |n| {
                let name = format!("new{n}");
                let (mut client, _) = Client::session(broker.addr, &name, true, 0);
                assert_eq!(client.subscribe(1, &[("kept/+", 1)]), [1]);
                for payload in &messages {
                    assert!(client.next_message().payload == *payload, "{name}");
                }
            });
            assert!(took <= 32, "new subscribers: {took} MiB");
        });
    }
}

/// How many clients have lost their connection to the room of the others.
fn closed_for_room(broker: &Broker) -> usize {
    broker.count(|e| e.to_string().contains("packet_room_needed"))
}

/// Sets its flag at the end, a panic included: the other clients of the test wait
/// for it.
struct Passed<'a>(&'a AtomicU64);
impl Drop for Passed<'_> {
    fn drop(&mut self) {
        self.0.store(1, Ordering::Relaxed);
    }
}

/// `message` gets through at least three times, and until a client has lost its
/// connection to the room of the others: the first ones may come before the
/// broker has read enough to lack room.
fn gets_through(broker: &Broker, mut message: impl FnMut()) {
    let start = Instant::now();
    for passed in 1.. {
        message();
        if passed >= 3 && closed_for_room(broker) > 0 {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(90), "nobody closed");
    }
}

/// The messages at QoS 1 and 2 that a client may have under way.
const PLACES: u8 = 20;

/// Clients that owe all their PUBRELs and go on with twelve messages of 64 KiB: the
/// broker cannot take these, and they need more than the part of the packets that
/// arrive, 4 MiB here. Another client gets its own messages through, as those
/// that keep the room for nothing lose their connection.
#[test]
fn clients_that_owe_their_pubrels_leave_the_room_to_the_others() {
    const SILENT: usize = 6;
    // What each may keep its room: 5 s from the last that it was given, and a
    // second for each 32 KiB that have come since. The last to go ends after all
    // the others.
    const KEEPS: Duration = Duration::from_secs(5 + 2);
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\n",
        &["--storage-mode", "volatile"],
    );
    // The longest packet, but for a few bytes.
    let long = vec![b'l'; (1 << 20) - 16];
    let (begun, passed) = (AtomicU64::new(0), AtomicU64::new(0));
    let took = growth(&broker, SILENT + 1, |n| {
        if n == SILENT {
            let _passed = Passed(&passed);
            reaches(&begun, SILENT as u64);
            let (mut other, _) = Client::session(broker.addr, "other", true, 0);
            gets_through(&broker, || {
                other.send(&publish("others", 1, false, 1, None, &long));
                let answer = other.read_within(KEEPS * SILENT as u32);
                assert!(matches!(answer, Read1::Packet(0x40, _)), "{answer:?}");
            });
            return;
        }
        let mut silent = Client::open(broker.addr, &format!("silent{n}"));
        let mut connect = b"\0\x04MQTT\x04\x02\0\0".to_vec();
        field(silent.name.as_bytes(), &mut connect);
        silent.send(&packet(0x10, &connect));
        assert_eq!(silent.expect(0x20), [0, 0]);
        let publish = |id: u16, payload: &[u8]| {
            let mut body = b"\0\x01t".to_vec();
            body.extend_from_slice(&id.to_be_bytes());
            body.extend_from_slice(payload);
            packet(0x34, &body)
        };
        for id in 1..=u16::from(PLACES) {
            silent.send(&publish(id, b"short"));
            assert_eq!(silent.expect(0x50), id.to_be_bytes());
        }
        // Its system holds what the broker does not read.
        for id in 1..=12 {
            silent.send(&publish(u16::from(PLACES) + id, &[b'k'; 64 << 10]));
        }
        begun.fetch_add(1, Ordering::Relaxed);
        reaches(&passed, 1);
    });
    let closed = closed_for_room(&broker);
    assert!((1..=SILENT).contains(&closed), "{closed} closed");
    assert!(took <= 16, "{took} MiB");
}

/// Clients that send long SUBSCRIBE packets one after the other and read no
/// answer: these stay in the part of the packets that arrive, 4 MiB here, until
/// they have left. Another client gets its own messages through, as each of the
/// others loses its connection once it has had its time.
#[test]
fn clients_that_read_no_long_answer_leave_the_room_to_the_others() {
    const SILENT: usize = 2;
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\nmqttiumd_max_topic_bytes 1\n",
        &["--storage-mode", "volatile"],
    );
    // Each filter is longer than this broker allows. It has its code, 0x97, and
    // costs no request of the core.
    let filters = b"\0\x02aa\0".repeat(200_000);
    let subscribe = packet(0x82, &[&b"\0\x01\0"[..], &filters].concat());
    let long = vec![b'l'; (1 << 20) - 16];
    let begun = AtomicU64::new(0);
    let took = growth(&broker, SILENT + 1, |n| {
        if n == SILENT {
            reaches(&begun, SILENT as u64);
            let (mut other, _) = Client::session(broker.addr, "other", true, 0);
            for id in 1..=3 {
                other.send(&publish("o", 1, false, id, None, &long));
                let answer = other.read_within(Duration::from_secs(30));
                assert!(matches!(answer, Read1::Packet(0x40, _)), "{answer:?}");
            }
            return;
        }
        let (mut silent, _) = Client::session(broker.addr, &format!("silent{n}"), true, 0);
        // The answers wait in the broker, not in the buffer of this socket,
        // which the kernel lets grow to 32 MiB.
        let socket = socket2::SockRef::from(&silent.writer);
        socket.set_recv_buffer_size(4 << 10).unwrap();
        // 200 answers of 200 KB, were they all to wait.
        let sent = (1..=100).take_while(|sent| {
            if *sent == 10 {
                begun.fetch_add(1, Ordering::Relaxed);
            }
            silent.writer.write_all(&subscribe).is_ok()
        });
        assert!(sent.count() < 100, "the broker took them all");
    });
    let closed = closed_for_room(&broker);
    assert_eq!(closed, SILENT);
    assert!(took <= 12, "{took} MiB");
}

/// Holds the part of the packets that arrive, 4 MiB here, while `check` runs: six
/// clients send messages of 1 MiB, each fast enough to keep its room, for twelve
/// seconds at most. A client whose message waits, for ten seconds or more, shows
/// that it is full.
fn while_the_room_is_full(broker: &Broker, check: impl FnOnce()) {
    const HOLD: u64 = 6;
    let (begun, checked) = (AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| {
        let _checked = Passed(&checked);
        for n in 0..HOLD {
            let (begun, checked) = (&begun, &checked);
            scope.spawn(move || {
                let (mut holds, _) = Client::session(broker.addr, &format!("holds{n}"), true, 0);
                let long = publish("held", 0, false, 0, None, &vec![b'h'; (1 << 20) - 16]);
                for part in long.chunks(8 << 10) {
                    holds.send(part);
                    begun.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(100));
                    if checked.load(Ordering::Relaxed) != 0 {
                        return;
                    }
                }
            });
        }
        reaches(&begun, HOLD);
        let message = publish("waits", 1, false, 1, None, &[b'w'; 100 << 10]);
        let _waits = (0..20)
            .find_map(|n| {
                let (mut client, _) = Client::session(broker.addr, &format!("waits{n}"), true, 0);
                client.send(&message);
                let answer = client.read_within(Duration::from_millis(300));
                (answer == Read1::Silent).then_some(client)
            })
            .expect("the room is not full");
        check();
    });
}

/// A client with a Will on `ended/will/<name>`, which has `sent` that.
fn begins(broker: &Broker, keep_alive: u16, name: &str, sent: &[u8]) -> Client {
    let will = Will {
        topic: format!("ended/will/{name}"),
        payload: Vec::new(),
        retain: false,
    };
    let mut client = Client::open(broker.addr, name);
    let connect = connect_with(keep_alive, name, true, 0, Some(&will));
    assert_eq!(client.connect(&connect).1, 0);
    client.send(sent);
    client
}

/// A client that begins a message, waits for room and says nothing more is found
/// after one and a half Keep Alive, though the room is still full. One that sends
/// a byte from time to time is not, nor one that would send more and cannot, since
/// the broker does not read it: its system answers for it.
#[test]
fn a_client_that_falls_silent_while_it_waits_is_found_at_its_keep_alive() {
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\n",
        &["--storage-mode", "volatile"],
    );
    let (mut watches, _) = Client::session(broker.addr, "watches", true, 0);
    watches.subscribe(1, &[("ended/#", 0)]);
    while_the_room_is_full(&broker, || {
        let long = publish("message", 0, false, 0, None, &vec![b'm'; (1 << 20) - 16]);
        let begins = |name: &str| begins(&broker, 1, name, &long[..10 << 10]);
        let (_silent, mut slow, blocked) = (begins("silent"), begins("slow"), begins("blocked"));
        std::thread::scope(|scope| {
            scope.spawn(|| (&blocked.writer).write_all(&long[10 << 10..]));
            let mut wills = Vec::new();
            for step in 0..18 {
                slow.send(b"m");
                if let Read1::Packet(first, body) = watches.read_within(Duration::from_millis(500))
                {
                    wills.push((message(first, &body).topic, step));
                }
            }
            let _ = blocked.writer.shutdown(std::net::Shutdown::Both);
            // 1.5 s, and as much again.
            let found = [("ended/will/silent".to_owned(), 0..=6)];
            assert_eq!(wills.len(), found.len(), "{wills:?}");
            for ((name, step), (expected, within)) in wills.iter().zip(found) {
                assert!(*name == expected && within.contains(step), "{wills:?}");
            }
        });
    });
}

/// A client that ends its connection in the middle of a message that waits for
/// room, or whose system resets it, has its Will published though the room is
/// still full. One that ends behind a whole message and a DISCONNECT has its
/// message delivered once there is room, and no Will.
#[test]
fn a_client_that_ends_while_it_waits_for_room_is_known_at_once() {
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\n",
        &["--storage-mode", "volatile"],
    );
    let (mut watches, _) = Client::session(broker.addr, "watches", true, 0);
    watches.subscribe(1, &[("ended/#", 0)]);
    while_the_room_is_full(&broker, || {
        let begins = |name: &str, sent: &[u8]| begins(&broker, 0, name, sent);
        let long = publish("ended/message", 0, false, 0, None, &[b'm'; 100 << 10]);
        drop(begins("whole", &[&long[..], &DISCONNECT].concat()));
        drop(begins("closes", &long[..10 << 10]));
        let resets = begins("resets", &long[..10 << 10]);
        let now = Some(Duration::ZERO);
        socket2::SockRef::from(&resets.writer)
            .set_linger(now)
            .unwrap();
        drop(resets);
        // The first of the line would have a turn after five seconds.
        let mut wills = [(); 2].map(|()| match watches.read_within(Duration::from_secs(3)) {
            Read1::Packet(first, body) => message(first, &body).topic,
            other => panic!("{other:?}"),
        });
        wills.sort();
        assert_eq!(wills, ["ended/will/closes", "ended/will/resets"]);
    });
    assert_eq!(watches.next_message().topic, "ended/message");
    watches.silent_for(Duration::from_millis(300));
}

/// Six clients send a SUBSCRIBE of 1 MiB each, which is more than the part of
/// the packets that arrive, 4 MiB here, and whose filters the core takes for
/// seconds. The messages of 16 KiB of another client do not wait for them.
#[test]
fn a_short_message_does_not_wait_for_long_requests() {
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\n\
         mqttiumd_max_subscriptions 32768\nmqttiumd_max_subscriptions_per_client 32768\n",
        &["--storage-mode", "volatile"],
    );
    let filters = b"\0\x01a\0".repeat(262_000);
    let subscribe = packet(0x82, &[&b"\0\x01\0"[..], &filters].concat());
    let (begun, ended) = (AtomicU64::new(0), AtomicU64::new(0));
    let start = Instant::now();
    let longest = std::thread::scope(|scope| {
        for n in 0..6 {
            let (broker, subscribe, begun, ended) = (&broker, &subscribe, &begun, &ended);
            scope.spawn(move || {
                let (mut asks, _) = Client::session(broker.addr, &format!("asks{n}"), true, 0);
                let (first, rest) = subscribe.split_at(64 << 10);
                asks.send(first);
                begun.fetch_add(1, Ordering::Relaxed);
                asks.send(rest);
                let answer = asks.read_within(Duration::from_secs(120));
                ended.fetch_add(1, Ordering::Relaxed);
                assert!(matches!(answer, Read1::Packet(0x90, _)), "{answer:?}");
            });
        }
        reaches(&begun, 6);
        let (mut other, _) = Client::session(broker.addr, "other", true, 0);
        let mut longest = Duration::ZERO;
        while ended.load(Ordering::Relaxed) < 6 {
            let sent = Instant::now();
            other.send(&publish("others", 1, false, 1, None, &[b's'; 16 << 10]));
            let answer = other.read_within(Duration::from_secs(120));
            assert!(matches!(answer, Read1::Packet(0x40, _)), "{answer:?}");
            longest = longest.max(sent.elapsed());
        }
        longest
    });
    let all = start.elapsed();
    assert!(longest * 4 < all, "{longest:?} of {all:?}");
    assert_eq!(closed_for_room(&broker), 0);
}

/// Clients of MQTT 3.1.1 without a Keep Alive that read a few bytes from time to
/// time: their sockets take no more of what they are sent, messages for some and
/// long answers for the others, and the answers to their messages under way, all
/// that they may have, wait behind it. The broker cannot take what they go on sending, which is more
/// than the part of the packets that arrive, 4 MiB here. Another client gets its
/// own messages through, as those that read too little lose their connection.
#[test]
fn clients_that_read_too_little_leave_the_room_to_the_others() {
    // Six have messages to read, two have answers.
    const SLOW: usize = 8;
    let broker = Broker::configured(
        "mqttiumd_transit_messages_limit 12M\nmqttiumd_max_topic_bytes 1\n",
        &["--storage-mode", "volatile"],
    );
    let publish = |first: u8, topic: u8, id: &[u8], length: usize| {
        let mut body = [&[0, 1, topic][..], id].concat();
        body.resize(body.len() + length, b'p');
        packet(first, &body)
    };
    // As in the test before.
    let filters = b"\0\x02aa\0".repeat(200_000);
    let subscribe = packet(0x82, &[&b"\0\x01"[..], &filters].concat());
    let [ready, begun, passed] = [(); 3].map(|()| AtomicU64::new(0));
    let took = growth(&broker, SLOW + 1, |n| {
        let mut client = Client::open(broker.addr, &format!("client{n}"));
        let mut connect = b"\0\x04MQTT\x04\x02\0\0".to_vec();
        field(client.name.as_bytes(), &mut connect);
        if n == SLOW {
            let _passed = Passed(&passed);
            client.send(&packet(0x10, &connect));
            assert_eq!(client.expect(0x20), [0, 0]);
            reaches(&ready, SLOW as u64);
            // The system takes 1.7 MiB for a socket that nobody reads.
            for _ in 0..20 {
                client.send(&publish(0x30, b'd', &[], 256 << 10));
            }
            client.send(&[0xc0, 0]);
            client.expect(0xd0);
            ready.fetch_add(1, Ordering::Relaxed);
            reaches(&begun, SLOW as u64);
            gets_through(&broker, || {
                client.send(&publish(0x32, b'o', &[0, 1], (1 << 20) - 16));
                let answer = client.read_within(Duration::from_secs(60));
                assert!(matches!(answer, Read1::Packet(0x40, _)), "{answer:?}");
            });
            return;
        }
        let socket = socket2::SockRef::from(&client.writer);
        socket.set_recv_buffer_size(4 << 10).unwrap();
        client.send(&packet(0x10, &connect));
        assert_eq!(client.expect(0x20), [0, 0]);
        if n < 6 {
            client.send(&packet(0x82, b"\0\x01\0\x01d\0"));
            assert_eq!(client.expect(0x90), [0, 1, 0]);
        }
        ready.fetch_add(1, Ordering::Relaxed);
        reaches(&ready, SLOW as u64 + 1);
        if n >= 6 {
            for _ in 0..16 {
                client.send(&subscribe);
            }
        }
        for id in 1..=PLACES {
            client.send(&publish(0x32, b's', &[0, id], 1));
        }
        // Its system holds what the broker does not read.
        for id in PLACES + 1..=PLACES + 12 {
            client.send(&publish(0x32, b's', &[0, id], 64 << 10));
        }
        begun.fetch_add(1, Ordering::Relaxed);
        let mut some = [0; 1_024];
        while passed.load(Ordering::Relaxed) == 0 {
            std::thread::sleep(Duration::from_millis(250));
            if !matches!((&client.writer).read(&mut some), Ok(1..)) {
                break;
            }
        }
    });
    let closed = closed_for_room(&broker);
    assert!((1..=SLOW).contains(&closed), "{closed} closed");
    assert!(took <= 20, "{took} MiB");
}

/// `mqttiumd_max_receivers` 2: a third subscriber of one filter is refused; a
/// message that three subscribers would have through two filters goes to none,
/// and to two once one gives up.
#[test]
fn a_small_limit_of_receivers() {
    small("mqttiumd_max_receivers 2\n", |broker| {
        let addr = broker.addr;
        assert_eq!(number(&broker.ready()["max_targets"]), Some(2));
        let mut clients =
            ["one", "two", "three"].map(|name| Client::session(addr, name, true, 0).0);
        assert_eq!(clients[0].subscribe(1, &[("a/b", 1)]), vec![1]);
        assert_eq!(clients[1].subscribe(1, &[("a/b", 1)]), vec![1]);
        assert_eq!(clients[2].subscribe(1, &[("a/b", 1)]), vec![QUOTA_EXCEEDED]);
        assert_eq!(clients[2].subscribe(2, &[("a/+", 1)]), vec![1]);
        let (mut source, _) = Client::session(addr, "source", true, KEEP);
        source.send(&publish("a/b", 1, false, 1, None, b"to three"));
        refused_publication(&mut source, 1, 1);
        assert_eq!(clients[2].unsubscribe(3, &["a/+"]), vec![0]);
        let (mut source, _) = Client::session(addr, "source", false, KEEP);
        assert_eq!(source.publish1("a/b", false, 2, None, b"to two"), 0);
        for client in &mut clients[..2] {
            assert_eq!(client.next_message().payload, b"to two");
        }
    });
}

/// `global_max_clients` 3: a message for two clients and two groups has more
/// receivers than there are clients, and not too many.
#[test]
fn a_message_for_more_groups_than_clients_are_left() {
    small("global_max_clients 3\n", |broker| {
        let addr = broker.addr;
        let filters = [("one", "$share/g/a"), ("two", "$share/h/+")];
        let mut clients = filters.map(|(name, group)| {
            let (mut client, _) = Client::session(addr, name, true, 0);
            assert_eq!(client.subscribe(1, &[("#", 1), (group, 1)]), vec![1, 1]);
            client
        });
        let (mut source, _) = Client::session(addr, "source", true, 0);
        assert_eq!(source.publish1("a", false, 1, None, b"to four"), 0);
        for client in &mut clients {
            for _ in 0..2 {
                assert_eq!(client.next_message().payload, b"to four");
            }
        }
    });
}

// -- 1. References -------------------------------------------------------------

/// The message references the messages may hold (57,344, seven eighths of
/// 65,536): offline QoS 1 obligations hold all but one; a publication to three
/// online subscribers needs two, for those at QoS 1, and is refused whole
/// (PUBACK 0x97, `publication_rejected`): no subscriber receives it, not even
/// the one at QoS 0, which holds no reference. The publication that takes the
/// last reference is accepted, the next refused.
/// A client is cut there, its Will for one of the held sessions: the Will is
/// published, and the client comes back. When that session drains its 113
/// deliveries, exactly 112 references are usable again, and the mixed
/// publication is then admitted and served to all three.
#[test]
fn references_at_their_limit() {
    let broker = Broker::configured(SMALL_STORE, &[]);
    let addr = broker.addr;
    let start = Instant::now();
    // 1,023 held sessions on `held/most`; session 0 also on `held/one`.
    const HELD: usize = TARGETS - 1;
    let setup = Setup::begin(&broker);
    parallel(0..HELD, MAKERS, |index| {
        let name = format!("held-{index:04}");
        if index == 0 {
            setup.offline_subscriber(&name, &[("held/most", 1), ("held/one", 1)]);
        } else {
            setup.offline_subscriber(&name, &[("held/most", 1)]);
        }
    });
    setup.end();
    elapsed(start, "held sessions");
    let (mut zero, _) = Client::session(addr, "mixed-zero", true, 0);
    assert_eq!(zero.subscribe(1, &[("mixed", 0)]), vec![0]);
    let mut ones = ["mixed-one", "mixed-two"].map(|name| {
        let (mut client, _) = Client::session(addr, name, false, 300);
        assert_eq!(client.subscribe(1, &[("mixed", 1)]), vec![1]);
        client
    });
    let (mut source, _) = Client::session(addr, "source", true, 0);
    // 56 x 1,023 + 55 = 57,343 references: one left.
    assert_eq!(56 * HELD + 55, REFERENCES / 8 * 7 - 1);
    let most = source.publish1_many("held/most", false, None, &payloads("most", 56));
    assert!(most.iter().all(|&r| r == 0), "held/most: {most:02x?}");
    let last = source.publish1_many("held/one", false, None, &payloads("one", 55));
    assert!(last.iter().all(|&r| r == 0), "held/one: {last:02x?}");
    elapsed(start, "57,343 references held");

    // Two references needed, one left: refused whole.
    let mark = broker.mark();
    assert_eq!(
        source.publish1("mixed", false, 1, None, b"no-partial-fanout"),
        QUOTA_EXCEEDED,
        "a publication short of references"
    );
    // The store refused the admission whole, certainly.
    broker.wait_event("certain refusal", Duration::from_secs(10), |e| {
        seq(e) > mark
            && kind(e) == "store_result"
            && e["command_kind"] == "Admission"
            && detail(e, "outcome") == "RejectedCertain"
    });
    zero.silent_for(Duration::from_millis(200));
    for one in &mut ones {
        one.silent_for(Duration::from_millis(200));
    }
    // The last reference, then none.
    assert_eq!(
        source.publish1("held/one", false, 1, None, b"last"),
        0,
        "the 57,344th reference"
    );
    assert_eq!(
        source.publish1("held/one", false, 1, None, b"over"),
        QUOTA_EXCEEDED,
        "the 57,345th reference"
    );
    let will = Will {
        topic: "held/one".into(),
        payload: b"cut".to_vec(),
        retain: false,
    };
    let mut cut = Client::open(addr, "cut");
    assert_eq!(
        cut.connect(&connect("cut", true, 0, Some(&will))),
        (false, 0)
    );
    drop_transport(cut);
    let mut back = Client::open(addr, "cut, back");
    assert_eq!(back.connect(&connect("cut", true, 0, None)), (false, 0));
    back.disconnect();

    // Release: session 0 drains its 112 deliveries, and the Will.
    let finished = broker.count(|e| kind(e) == "core_finish_observed");
    let (mut drain, present) = Client::session(addr, "held-0000", false, KEEP);
    assert!(present);
    for _ in 0..112 {
        let value = drain.next_message();
        assert_eq!(value.qos, 1);
        assert!(
            value.topic == "held/most" || value.topic == "held/one",
            "{value:?}"
        );
    }
    assert_eq!(drain.next_message().payload, will.payload);
    drain.silent_for(Duration::from_millis(200));
    drain.disconnect();
    wait_for_release(&broker, finished + 113);
    // Exactly the 112 references of the messages are usable again.
    let refill = source.publish1_many("held/one", false, None, &payloads("refill", 112));
    assert!(refill.iter().all(|&r| r == 0), "refill: {refill:02x?}");
    assert_eq!(
        source.publish1("held/one", false, 1, None, b"over-again"),
        QUOTA_EXCEEDED,
        "the 113th reference after a release of 112"
    );
    // Release again, then the mixed publication is admitted and served.
    let finished = broker.count(|e| kind(e) == "core_finish_observed");
    let (mut drain, _) = Client::session(addr, "held-0000", false, KEEP);
    for _ in 0..112 {
        assert_eq!(drain.next_message().topic, "held/one");
    }
    drain.silent_for(Duration::from_millis(200));
    drain.disconnect();
    wait_for_release(&broker, finished + 112);
    assert_eq!(
        source.publish1("mixed", false, 1, None, b"capacity-restored"),
        0
    );
    let [first, second] = &mut ones;
    for (reader, qos) in [(&mut zero, 0), (first, 1), (second, 1)] {
        let value = reader.next_message();
        assert_eq!(
            (value.payload.as_slice(), value.qos),
            (&b"capacity-restored"[..], qos)
        );
        reader.silent_for(Duration::from_millis(150));
    }
    elapsed(start, "references");
}

/// Waits until the durable Finish of every delivery acknowledged so far
/// is applied: the journal holds `finished` `core_finish_observed`
/// records, one per delivery. 60 s is a watchdog only.
fn wait_for_release(broker: &Broker, finished: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let now = broker.count(|e| kind(e) == "core_finish_observed");
        if now >= finished {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{now} Finish records applied, {finished} expected"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Stores `count` sessions `{prefix}-{index}` with Session Expiry Interval
/// `expiry`, each closed by a normal DISCONNECT, `MAKERS` at once.
fn fill_sessions(setup: &Setup<'_>, prefix: &str, range: std::ops::Range<usize>, expiry: u32) {
    parallel(range, MAKERS, |index| {
        let (client, present) = setup.session(&format!("{prefix}-{index:04}"), true, expiry);
        assert!(!present);
        client.disconnect();
    });
}

/// Waits until the broker has applied every session lifecycle operation
/// it was asked for: the last `session_cardinality` record shows none
/// waiting. A DISCONNECT is answered by the close at once, while the
/// detachment it causes is applied later, one lifecycle operation at a
/// time: after a fill of thousands of sessions that queue lasts seconds,
/// and a CONNECT behind it outlives its 3-second deadline (closed with
/// `connect_deadline`, no CONNACK). Returns how long the wait took.
fn settle(broker: &Broker) -> Duration {
    let start = Instant::now();
    loop {
        let idle = broker.with_events(|events| {
            events
                .iter()
                .rev()
                .find(|e| kind(e) == "session_cardinality")
                .is_some_and(|e| number(detail(e, "lifecycle_requests")) == Some(0))
        });
        if idle {
            std::thread::sleep(Duration::from_millis(300));
            let still = broker.with_events(|events| {
                events
                    .iter()
                    .rev()
                    .find(|e| kind(e) == "session_cardinality")
                    .is_some_and(|e| number(detail(e, "lifecycle_requests")) == Some(0))
            });
            if still {
                return start.elapsed();
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(300),
            "the lifecycle queue never drained"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// The number of finite session-expiry timers the last `expiry_inventory`
/// record counts.
fn finite_timers(broker: &Broker) -> Option<u64> {
    broker.with_events(|events| {
        events
            .iter()
            .rev()
            .find(|e| kind(e) == "expiry_inventory")
            .and_then(|e| number(detail(e, "finite_timers")))
    })
}

/// A new ClientID's CONNECT: (session present, reason code), and whether
/// the broker then closes the connection.
fn try_session(
    addr: SocketAddr,
    client_id: &str,
    expiry: u32,
    will: Option<&Will>,
) -> (bool, u8, Client) {
    let mut client = Client::open(addr, client_id);
    let (present, reason) = client.connect(&connect(client_id, true, expiry, will));
    (present, reason, client)
}

/// A refused CONNECT: CONNACK `reason` with Session Present 0, then the
/// close.
fn refused(addr: SocketAddr, client_id: &str, will: Option<&Will>, reason: u8) {
    let (present, code, mut client) = try_session(addr, client_id, 0, will);
    assert_eq!(
        (present, code),
        (false, reason),
        "{client_id}: refusal CONNACK"
    );
    assert_eq!(
        client.read_within(Duration::from_secs(5)),
        Read1::Closed,
        "{client_id}: close after refusal"
    );
}

// -- 3. Session expiry with the store full ------------------------------------

/// Seconds a filler session outlives its close: more than the fill of
/// 4,095 sessions takes on the reference machine (about 60 s).
const FINITE: u32 = 120;

/// The session store at its limit (4,096): an offline witness with an
/// infinite expiry and 4,095 sessions with a finite one. A new ClientID is
/// refused (CONNACK 0x97, Session Present 0) and nothing is evicted.
/// Finite expiry, never earlier than the interval, returns capacity: a
/// newcomer is accepted; once every finite session has expired, the whole
/// capacity is usable again (4,095 new sessions, then a refusal), and the
/// witness keeps its session throughout. While the 4,095 finite sessions
/// expire together, their expiries share the store's group commits and
/// leave places to opens (records 0069 and 0030): the newcomer's CONNECT
/// is answered at the first expiry, within its 3-second deadline, not
/// after the whole wave.
#[test]
#[ignore = "on demand: about three minutes (4,095 sessions expire together); was a finding until the expiries of distinct sessions were batched and left places to opens"]
fn session_expiry_with_the_session_store_full() {
    let broker = Broker::with_sessions();
    let addr = broker.addr;
    let setup = Setup::begin(&broker);
    setup.offline_subscriber("expiry-witness", &[("expiry/capacity", 1)]);
    let start = Instant::now();
    fill_sessions(&setup, "expiring", 0..SESSIONS - 1, FINITE);
    setup.end();
    elapsed(start, "4,095 finite sessions");
    let lag = settle(&broker);
    let filled = start.elapsed();
    eprintln!("detachments applied {lag:?} after the last close");
    assert_eq!(finite_timers(&broker), Some(SESSIONS as u64 - 1));
    assert!(
        filled < Duration::from_secs(u64::from(FINITE) - 20),
        "the fill ({filled:?}) must end well before the first expiry ({FINITE} s)"
    );
    refused(addr, "expiry-over", None, QUOTA_EXCEEDED);
    // Not before the first finite session's interval has run.
    let first_expiry = start + Duration::from_secs(u64::from(FINITE));
    let accepted_at = loop {
        let (present, reason, client) = try_session(addr, "expiry-newcomer", 0, None);
        if reason == 0 {
            assert!(!present);
            client.disconnect();
            break Instant::now();
        }
        assert_eq!(reason, QUOTA_EXCEEDED, "newcomer refusal");
        assert!(
            start.elapsed() < filled + Duration::from_secs(u64::from(FINITE) + 30),
            "expiry did not return capacity"
        );
        std::thread::sleep(Duration::from_millis(500));
    };
    assert!(
        accepted_at + Duration::from_millis(100) >= first_expiry,
        "capacity returned {:?} before the first finite interval ran",
        first_expiry - accepted_at
    );
    elapsed(start, "first capacity returned");
    // Every finite session expires; the witness remains.
    let all_expired = start + filled + Duration::from_secs(u64::from(FINITE));
    std::thread::sleep(all_expired.saturating_duration_since(Instant::now()));
    let waited = Instant::now();
    while finite_timers(&broker) != Some(0) {
        assert!(
            waited.elapsed() < Duration::from_secs(60),
            "finite sessions left: {:?}",
            finite_timers(&broker)
        );
        std::thread::sleep(Duration::from_millis(500));
    }
    elapsed(start, "every finite session expired");
    settle(&broker);
    let (witness, present) = Client::session(addr, "expiry-witness", false, KEEP);
    assert!(present, "the infinite witness was evicted");
    witness.disconnect();
    // The whole capacity is usable again: 4,095 new sessions, then none.
    let mut tries = 0;
    loop {
        let (_, reason, client) = try_session(addr, "expiry-probe", 0, None);
        if reason == 0 {
            client.disconnect();
            break;
        }
        tries += 1;
        assert!(tries < 60, "finite sessions never all expired");
        std::thread::sleep(Duration::from_millis(500));
    }
    let setup = Setup::begin(&broker);
    fill_sessions(&setup, "refill", 0..SESSIONS - 1, KEEP);
    setup.end();
    settle(&broker);
    refused(addr, "refill-over", None, QUOTA_EXCEEDED);
    let (witness, present) = Client::session(addr, "expiry-witness", false, KEEP);
    assert!(present);
    witness.disconnect();
    elapsed(start, "session expiry");
}

// -- 4. Retained topics under Message Expiry ------------------------------------

/// Seconds a retained value of the fill lives.
const RETAINED_TTL: u32 = 8;

fn retained_items(prefix: &str, range: std::ops::Range<usize>) -> Vec<(String, Vec<u8>)> {
    range
        .map(|i| (format!("{prefix}/{i:04}"), format!("slot:{i}").into_bytes()))
        .collect()
}

/// The retained inventory at its limit, every value with a Message Expiry
/// Interval: the last topic that fits is accepted and replayed, a replacement of
/// a held topic is accepted, a new topic is refused (PUBACK 0x97) and leaves
/// nothing retained. Expiry, never before the interval, returns the slots: a new
/// topic is accepted and replayed with RETAIN 1, no expired value is served, and
/// as many new topics fit as before, then none.
#[test]
fn retained_topics_at_their_limit_under_message_expiry() {
    let lines = format!("mqttiumd_max_retained_messages {FEW}\n");
    let broker = Broker::configured(&lines, &[]);
    let addr = broker.addr;
    let (mut source, _) = Client::session(addr, "retained-source", true, 0);
    let turn = fill_turn();
    let start = Instant::now();
    let fill = source.publish1_each(&retained_items("me/cap", 0..FEW), true, Some(RETAINED_TTL));
    drop(turn);
    assert!(
        fill.iter().all(|&r| r == 0),
        "fill: {:02x?}",
        fill.iter().position(|&r| r != 0)
    );
    let filled = start.elapsed();
    elapsed(start, "the retained topics");
    assert_eq!(
        source.publish1("me/cap/0001", true, 1, Some(RETAINED_TTL), b"replaced"),
        0,
        "a replacement at the limit"
    );
    assert_eq!(
        source.publish1("me/over", true, 1, Some(RETAINED_TTL), b"no-room"),
        QUOTA_EXCEEDED,
        "one retained topic more"
    );
    // At the limit, not past an expiry: the refusal was answered before
    // the first value of the fill could expire, `RETAINED_TTL` after its
    // PUBLISH, which left after `start`.
    assert!(
        start.elapsed() < Duration::from_secs(u64::from(RETAINED_TTL)),
        "the fill and the refusal took {:?}, past the first value's expiry",
        start.elapsed()
    );
    // The last admitted topic is served; the refused one holds nothing.
    let (mut reader, _) = Client::session(addr, "retained-reader", true, 0);
    reader.subscribe(1, &[("me/cap/0127", 1), ("me/cap/0001", 1), ("me/over", 1)]);
    let mut got: Vec<(String, Vec<u8>, bool)> = (0..2)
        .map(|_| {
            let m = reader.next_message();
            (m.topic, m.payload, m.retain)
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("me/cap/0001".into(), b"replaced".to_vec(), true),
            ("me/cap/0127".into(), b"slot:127".to_vec(), true),
        ]
    );
    reader.silent_for(Duration::from_millis(200));
    reader.disconnect();
    // Expiry returns the slots, not before the interval.
    let expires = start + Duration::from_secs(u64::from(RETAINED_TTL));
    let accepted_at = loop {
        let reason = source.publish1("me/over", true, 1, None, b"fits-after-expiry");
        if reason == 0 {
            break Instant::now();
        }
        assert_eq!(reason, QUOTA_EXCEEDED);
        assert!(
            start.elapsed() < filled + Duration::from_secs(u64::from(RETAINED_TTL) + 30),
            "expiry did not return a retained slot"
        );
        std::thread::sleep(Duration::from_millis(500));
    };
    assert!(
        accepted_at + Duration::from_millis(100) >= expires,
        "a slot returned before its value expired"
    );
    let (mut reader, _) = Client::session(addr, "retained-reader", true, 0);
    reader.subscribe(1, &[("me/over", 1)]);
    let m = reader.next_message();
    assert_eq!(
        (m.topic.as_str(), m.payload.as_slice(), m.retain),
        ("me/over", &b"fits-after-expiry"[..], true)
    );
    // The fill's values all expire: every slot is usable again.
    reader.silent_for(Duration::from_millis(100));
    reader.disconnect();
    std::thread::sleep(
        (start + filled + Duration::from_secs(u64::from(RETAINED_TTL) + 3))
            .saturating_duration_since(Instant::now()),
    );
    let (mut reader, _) = Client::session(addr, "retained-reader", true, 0);
    reader.subscribe(1, &[("me/#", 1)]);
    let m = reader.next_message();
    assert_eq!(
        m.topic, "me/over",
        "a value outlived its Message Expiry Interval"
    );
    reader.silent_for(Duration::from_millis(300));
    reader.disconnect();
    // Every slot comes back (no leak): all but one new topics fit, as the store
    // reclaims the expired values, then none. The reclamation is paced by
    // the maintenance lane: refused attempts are made again.
    let expired_at = Instant::now();
    let mut waiting = retained_items("me/again", 0..FEW - 1);
    while !waiting.is_empty() {
        let end = waiting.len().min(64);
        let reasons = source.publish1_each(&waiting[..end], true, None);
        assert!(
            reasons.iter().all(|&r| r == 0 || r == QUOTA_EXCEEDED),
            "refill: {reasons:02x?}"
        );
        // A refused topic holds nothing: it is published again later.
        let mut index = 0;
        waiting.retain(|_| {
            index += 1;
            index > end || reasons[index - 1] != 0
        });
        if reasons.contains(&QUOTA_EXCEEDED) {
            assert!(
                expired_at.elapsed() < Duration::from_secs(300),
                "{} expired slots still held after 300 s",
                waiting.len()
            );
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    eprintln!(
        "the expired slots usable {:.1} s after the expiry",
        expired_at.elapsed().as_secs_f64()
    );
    assert_eq!(
        source.publish1("me/again-over", true, 1, None, b"x"),
        QUOTA_EXCEEDED
    );
    // Clearing a topic returns its slot at once.
    assert_eq!(source.publish1("me/over", true, 1, None, b""), 0);
    assert_eq!(source.publish1("me/again-over", true, 1, None, b"x"), 0);
    elapsed(start, "retained expiry");
}

// -- 5. Wills at the session limit and at the destination limit -----------------

/// Waits for the close of `client` (its connection ends without a frame
/// the test reads further).
fn drop_transport(client: Client) {
    let _ = client.writer.shutdown(std::net::Shutdown::Both);
}

/// Thousands of clients lost at once, each with a Will, do not stand before
/// the one that watches them: what it is sent leaves while they are ended, so
/// its queue has room for every Will, though they are QoS 0 for it and would be
/// dropped.
#[test]
fn a_crowd_lost_at_once_has_all_its_wills_seen() {
    const CROWD: usize = 3_000;
    // In memory: no commit of a store spreads the ends out.
    let broker = Broker::start(&["--storage-mode", "volatile"]);
    let (mut watcher, _) = Client::session(broker.addr, "watcher", true, 0);
    watcher.subscribe(1, &[("gone/#", 0)]);
    let crowd = std::sync::Mutex::new(Vec::with_capacity(CROWD));
    parallel(0..CROWD, MAKERS, |index| {
        let name = format!("crowd-{index}");
        let will = Will {
            topic: format!("gone/{index}"),
            payload: b"gone".to_vec(),
            retain: false,
        };
        let mut client = Client::open(broker.addr, &name);
        assert_eq!(
            client.connect(&connect(&name, true, 0, Some(&will))),
            (false, 0)
        );
        crowd.lock().unwrap().push(client);
    });
    drop(crowd);
    let seen: BTreeSet<_> = (0..CROWD).map(|_| watcher.next_message().topic).collect();
    assert_eq!(seen.len(), CROWD);
}

/// The session store full while a Will source is connected: a new
/// ClientID with a Will is refused (CONNACK 0x97) and evicts nothing; the
/// source's own ClientID with Clean Start takes over its slot: the old
/// Will is admitted before the new CONNACK, and the new Will is cancelled
/// by a normal DISCONNECT. The offline witness receives the old Will and
/// nothing else. When the source's session ends, one session fits again,
/// and the next is refused.
#[test]
fn a_will_with_the_session_store_full() {
    let broker = Broker::configured(
        &format!("global_max_clients {FEW}\n"),
        &["--max-connections", &FEW.to_string()],
    );
    let addr = broker.addr;
    let start = Instant::now();
    let old = Will {
        topic: "will/full/status".into(),
        payload: b"old-will-before-full-capacity-replacement".to_vec(),
        retain: false,
    };
    let mut source = Client::open(addr, "full-source");
    assert_eq!(
        source.connect(&connect("full-source", true, 0, Some(&old))),
        (false, 0)
    );
    let setup = Setup::begin(&broker);
    setup.offline_subscriber("full-witness", &[("will/full/#", 1)]);
    fill_sessions(&setup, "full", 0..FEW - 2, KEEP);
    setup.end();
    elapsed(start, "the sessions");
    settle(&broker);
    let unaccepted = Will {
        payload: b"unaccepted-will".to_vec(),
        ..old.clone()
    };
    refused(addr, "full-overflow", Some(&unaccepted), QUOTA_EXCEEDED);
    source.ping();
    // Clean Start on the source's ClientID: its own slot is reused.
    let mark = broker.mark();
    let new = Will {
        payload: b"new-will-must-be-cancelled".to_vec(),
        ..old.clone()
    };
    let mut replacement = Client::open(addr, "full-replacement");
    assert_eq!(
        replacement.connect(&connect("full-source", true, 0, Some(&new))),
        (false, 0),
        "Clean Start of a connected ClientID at full capacity"
    );
    let admitted = broker.wait_event("the old Will's admission", Duration::from_secs(10), |e| {
        seq(e) > mark && kind(e) == "will_admitted"
    });
    let connack = broker.wait_event("the replacement CONNACK", Duration::from_secs(10), |e| {
        seq(e) > mark && kind(e) == "frame_queued" && detail(e, "packet_kind") == "CONNACK"
    });
    assert!(
        seq(&admitted) < seq(&connack),
        "the CONNACK preceded the old Will's admission"
    );
    // The takeover reused the slot: still full.
    refused(addr, "full-overflow-again", None, QUOTA_EXCEEDED);
    drop(source);
    replacement.disconnect();
    let (mut witness, present) = Client::session(addr, "full-witness", false, KEEP);
    assert!(present, "the witness was evicted");
    let will = witness.next_message();
    assert_eq!(
        (will.topic.as_str(), will.payload.as_slice(), will.qos),
        ("will/full/status", old.payload.as_slice(), 1)
    );
    witness.silent_for(Duration::from_millis(300));
    witness.disconnect();
    // The source's session has ended (expiry 0): one slot, then none.
    let (after, _) = Client::session(addr, "full-after", true, KEEP);
    after.disconnect();
    refused(addr, "full-after-over", None, QUOTA_EXCEEDED);
    elapsed(start, "will at full sessions");
}

/// The store full of the messages one client has yet to acknowledge, and
/// that client cut: its Will finds no room. The client comes back, which is
/// the only way to make some: it is let in within the CONNECT deadline and
/// receives its messages; the Will then reaches the watcher, once, and
/// publications are accepted again. `noticed`: the broker saw the cut before
/// the client came back, or takes the old connection over. The journal says
/// that the store refuses messages.
fn a_cut_client_empties_the_store_it_fills(mode: &str) {
    let broker = Broker::start(&["--storage-mode", mode, "--stored-messages-limit", "1M"]);
    let addr = broker.addr;
    let will = Will {
        topic: "status/reader".into(),
        payload: vec![b'w'; 32_768],
        retain: false,
    };
    let (mut watcher, _) = Client::session(addr, "watcher", true, 0);
    assert_eq!(watcher.subscribe(1, &[("status/#", 1)]), [1]);
    let (mut producer, _) = Client::session(addr, "producer", true, 0);
    let mut reader = Client::open(addr, "reader");
    let connect = connect("reader", false, KEEP, Some(&will));
    assert_eq!(reader.connect(&connect), (false, 0));
    assert_eq!(reader.subscribe(1, &[("work/#", 1)]), [1]);
    for noticed in [true, false] {
        // Half the size of the Will: once one is refused, so is the Will.
        let mut held = 0;
        while producer.publish1("work/item", false, 1, None, &[b'm'; 16_384]) == 0 {
            // Received, not acknowledged.
            assert_eq!(reader.read().0 >> 4, 3);
            held += 1;
        }
        assert!(held > 8, "{mode}: refused after {held} messages");
        for _ in 0..5 {
            assert_ne!(
                producer.publish1("work/item", false, 1, None, &[b'm'; 16_384]),
                0
            );
        }
        let mark = broker.mark();
        if noticed {
            drop_transport(reader);
            broker.wait_event("the cut", Duration::from_secs(10), |e| {
                seq(e) > mark && kind(e) == "connection_closed"
            });
        }
        let mut back = Client::open(addr, "reader, back");
        let sent = Instant::now();
        back.send(&connect);
        let answer = back.read_within(Duration::from_secs(20));
        assert!(
            matches!(&answer, Read1::Packet(0x20, body) if body[..2] == [1, 0]),
            "{mode}, cut noticed {noticed}: the CONNECT of the client whose {held} messages fill \
             the store was answered {answer:?} after {:?}",
            sent.elapsed()
        );
        for _ in 0..held {
            assert_eq!(back.next_message().topic, "work/item");
        }
        assert_eq!(watcher.next_message().payload, will.payload);
        watcher.silent_for(Duration::from_millis(300));
        reader = back;
    }
    assert_eq!(producer.publish1("work/item", false, 1, None, b"m"), 0);
    // The journal says that the store refuses, not each refusal.
    let refusing =
        |e: &Value| kind(e) == "stored_messages_refused" && detail(e, "state") == "refusing";
    broker.wait_event("the refusals", Duration::from_secs(10), refusing);
    let said: Vec<_> = broker.events().into_iter().filter(refusing).collect();
    assert!(matches!(said.len(), 1 | 2), "{mode}: {said:?}");
    assert_eq!(detail(&said[0], "limit"), "message_bytes", "{mode}");
}

#[test]
fn a_cut_client_empties_the_durable_store_it_fills() {
    a_cut_client_empties_the_store_it_fills("durable");
}

#[test]
fn a_cut_client_empties_the_log_store_it_fills() {
    a_cut_client_empties_the_store_it_fills("log");
}

#[test]
fn a_cut_client_empties_the_volatile_store_it_fills() {
    a_cut_client_empties_the_store_it_fills("volatile");
}

/// `count` offline sessions `{prefix}-{index}` hold `filter`, and one
/// more, `{prefix}-{count}`, holds `extra`: `count + 1` sessions match a
/// topic both filters match, through two distinct route literals (each
/// literal holds at most 1,024 destinations).
fn matching_sessions(broker: &Broker, prefix: &str, count: usize, filter: &str, extra: &str) {
    let setup = Setup::begin(broker);
    parallel(0..count, MAKERS, |index| {
        setup.offline_subscriber(&format!("{prefix}-{index:04}"), &[(filter, 1)]);
    });
    setup.offline_subscriber(&format!("{prefix}-{count:04}"), &[(extra, 1)]);
    setup.end();
}

/// Resumes each session `{prefix}-{index}` of `range`, which must have
/// exactly one message, `payload` on `topic` at QoS 1, and acknowledges it.
fn drain_one_each(
    broker: &Broker,
    prefix: &str,
    range: std::ops::Range<usize>,
    topic: &str,
    payload: &[u8],
) {
    let setup = Setup::begin(broker);
    parallel(range, MAKERS, |index| {
        let (mut client, present) = setup.session(&format!("{prefix}-{index:04}"), false, KEEP);
        assert!(present);
        let m = client.next_message();
        assert_eq!(
            (m.topic.as_str(), m.payload.as_slice(), m.qos),
            (topic, payload, 1),
            "{prefix}-{index}"
        );
        client.silent_for(Duration::from_millis(50));
        client.disconnect();
    });
    setup.end();
}

/// A Will whose topic one session more than the limit matches is never truncated: it stays
/// pending (`will_deferred`, `fanout_capacity`, the intention preserved),
/// nothing is delivered, and connections progress. When one destination
/// unsubscribes, the same Will is admitted with as many targets as the limit and
/// each of them receives it once.
#[test]
fn a_will_at_the_destination_limit() {
    let broker = Broker::with_receivers(FEW);
    let addr = broker.addr;
    let start = Instant::now();
    matching_sessions(&broker, "wt", FEW, "will/p/#", "will/p/+");
    elapsed(start, "the destinations");
    let will = Will {
        topic: "will/p/x".into(),
        payload: b"pending-will-survives-fanout-pressure".to_vec(),
        retain: false,
    };
    let mut source = Client::open(addr, "wt-source");
    assert_eq!(
        source.connect(&connect("wt-source", true, 0, Some(&will))),
        (false, 0)
    );
    drop_transport(source);
    let deferred = broker.wait_event("the Will's deferral", Duration::from_secs(10), |e| {
        kind(e) == "will_deferred"
    });
    assert_eq!(detail(&deferred, "code"), "fanout_capacity", "{deferred}");
    assert_eq!(
        detail(&deferred, "durable_intention_preserved"),
        true,
        "{deferred}"
    );
    let (mut control, _) = Client::session(addr, "wt-0000", false, KEEP);
    control.silent_for(Duration::from_millis(300));
    control.ping();
    control.disconnect();
    assert_eq!(
        broker.count(|e| kind(e) == "will_admitted"),
        0,
        "a truncated Will was admitted"
    );
    let (mut last, _) = Client::session(addr, &format!("wt-{FEW:04}"), false, KEEP);
    assert_eq!(last.unsubscribe(2, &["will/p/+"]), vec![0]);
    let admitted = broker.wait_event("the Will's admission", Duration::from_secs(30), |e| {
        kind(e) == "will_admitted"
    });
    assert_eq!(
        number(detail(&admitted, "targets")),
        Some(FEW as u64),
        "{admitted}"
    );
    last.silent_for(Duration::from_millis(300));
    last.disconnect();
    drain_one_each(&broker, "wt", 0..FEW, "will/p/x", &will.payload);
    assert_eq!(broker.count(|e| kind(e) == "will_admitted"), 1);
    elapsed(start, "will at the limit of destinations");
}

// -- 6. Wildcard fan-out at the destination limit, output pressure ---------------

/// The answer to a QoS 1 or 2 PUBLISH whose destinations exceed the limit:
/// a refusal with Quota exceeded or Implementation specific error (the
/// two codes `docs/product-tcp.md` allows for a certain refusal), either
/// in the acknowledgement or in a DISCONNECT followed by the close.
fn refused_publication(client: &mut Client, qos: u8, id: u16) -> u8 {
    let (first, body) = client.read();
    let reason = match first >> 4 {
        4 | 5 => {
            assert_eq!(&body[..2], &id.to_be_bytes());
            ack_reason(&body)
        }
        0xe => {
            let reason = body.first().copied().unwrap_or(0);
            assert_eq!(
                client.read_within(Duration::from_secs(5)),
                Read1::Closed,
                "close after DISCONNECT"
            );
            reason
        }
        _ => panic!("QoS {qos}: unexpected {first:02x} {body:02x?}"),
    };
    assert!(
        reason == QUOTA_EXCEEDED || reason == 0x83,
        "QoS {qos} over the destination limit: reason {reason:02x}"
    );
    reason
}

/// 1,025 sessions match a topic through a multi-level and a single-level
/// wildcard. A QoS 0 publication is dropped whole (`qos0_dropped`,
/// `capacity_exceeded`) and QoS 1 and 2 ones are refused whole: no online
/// destination receives any of them. When one destination unsubscribes,
/// a QoS 1 publication is admitted with exactly 1,024 targets, each of
/// which receives it once.
#[test]
fn wildcard_fanout_at_the_destination_limit() {
    let broker = Broker::with_receivers(TARGETS);
    let addr = broker.addr;
    let start = Instant::now();
    matching_sessions(&broker, "ft", TARGETS, "fan/#", "fan/+/value");
    elapsed(start, "1,025 destinations");
    let (mut first, _) = Client::session(addr, "ft-0000", false, KEEP);
    let (mut last, _) = Client::session(addr, &format!("ft-{TARGETS:04}"), false, KEEP);
    let (mut source, _) = Client::session(addr, "ft-source", true, KEEP);
    let topic = "fan/room/value";
    let mark = broker.mark();
    source.send(&publish(topic, 0, false, 0, None, b"over-limit-qos0"));
    source.ping();
    broker.wait_event("the QoS 0 drop", Duration::from_secs(10), |e| {
        seq(e) > mark && kind(e) == "qos0_dropped" && detail(e, "reason") == "capacity_exceeded"
    });
    let mut reasons = Vec::new();
    for (qos, id) in [(1u8, 11u16), (2, 12)] {
        let (mut over, _) = Client::session(addr, "ft-source", false, KEEP);
        over.send(&publish(
            topic,
            qos,
            false,
            id,
            None,
            format!("over-limit-qos{qos}").as_bytes(),
        ));
        reasons.push(refused_publication(&mut over, qos, id));
    }
    eprintln!("over-limit refusals: {reasons:02x?}");
    first.silent_for(Duration::from_millis(300));
    last.silent_for(Duration::from_millis(100));
    // One destination less: exactly 1,024, admitted whole.
    assert_eq!(last.unsubscribe(2, &["fan/+/value"]), vec![0]);
    let (mut source, _) = Client::session(addr, "ft-source", false, KEEP);
    assert_eq!(
        source.publish1(topic, false, 13, None, b"exactly-1024-destinations"),
        0
    );
    let m = first.next_message();
    assert_eq!(m.payload, b"exactly-1024-destinations");
    first.silent_for(Duration::from_millis(100));
    first.disconnect();
    last.silent_for(Duration::from_millis(200));
    last.disconnect();
    drain_one_each(
        &broker,
        "ft",
        1..TARGETS,
        topic,
        b"exactly-1024-destinations",
    );
    elapsed(start, "wildcard fanout");
}

// -- 7. More receivers than an ordinary command names ---------------------------

/// The subscribers of the filter `many/#`: a command names at most 1,024
/// receivers one by one, and a message to more takes a command of its own.
const MANY: usize = 1_100;

/// The next message, whose exchange is completed at any QoS.
fn completed(client: &mut Client) -> Message {
    let received = client.next_message();
    if received.qos == 2 {
        client.send(&packet(0x50, &received.id.to_be_bytes()));
        client.expect(0x60);
        client.send(&packet(0x70, &received.id.to_be_bytes()));
    }
    received
}

/// Each of the subscribers of one filter gets each message once, at any QoS,
/// a retained one and a Will too, and no other: in both stores that keep
/// messages on disk.
#[test]
fn every_subscriber_of_one_filter_gets_the_message() {
    use nix::sys::resource::{Resource, getrlimit, setrlimit};
    let (_, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
    setrlimit(Resource::RLIMIT_NOFILE, hard, hard).unwrap();
    for extra in [
        &["--storage-mode", "durable"][..],
        &["--storage-mode", "log"],
    ] {
        let start = Instant::now();
        let broker = Broker::start(extra);
        let setup = Setup::begin(&broker);
        let mut readers = made(MANY, MAKERS, |index| {
            let (mut reader, _) = setup.session(&format!("many-{index}"), true, KEEP);
            assert_eq!(reader.subscribe(1, &[("many/#", 2)]), vec![2]);
            reader
        });
        setup.end();
        elapsed(start, "the subscribers");
        let mut everyone_reads = |payload: &[u8], qos: u8| {
            for reader in &mut readers {
                let received = completed(reader);
                assert_eq!(
                    (&*received.payload, received.qos),
                    (payload, qos),
                    "{extra:?} {}",
                    reader.name
                );
            }
        };
        let (mut source, _) = Client::session(broker.addr, "many-source", true, 0);
        source.send(&publish("many/x", 0, false, 0, None, b"at QoS 0"));
        everyone_reads(b"at QoS 0", 0);
        assert_eq!(source.publish1("many/x", false, 1, None, b"at QoS 1"), 0);
        everyone_reads(b"at QoS 1", 1);
        source.send(&publish("many/x", 2, false, 2, None, b"at QoS 2"));
        assert_eq!(accepted(ack_reason(&source.expect(0x50))), 0);
        source.send(&packet(0x62, &2u16.to_be_bytes()));
        source.expect(0x70);
        everyone_reads(b"at QoS 2", 2);
        assert_eq!(source.publish1("many/kept", true, 3, None, b"kept"), 0);
        everyone_reads(b"kept", 1);
        let will = Will {
            topic: "many/will".into(),
            payload: b"a Will".to_vec(),
            retain: false,
        };
        let mut leaving = Client::open(broker.addr, "many-leaving");
        let connack = leaving.connect(&connect("many-leaving", true, 0, Some(&will)));
        assert_eq!(connack, (false, 0));
        drop_transport(leaving);
        everyone_reads(b"a Will", 1);
        let (mut late, _) = Client::session(broker.addr, "many-late", true, 0);
        assert_eq!(late.subscribe(1, &[("many/#", 1)]), vec![1]);
        let retained = late.next_message();
        assert!(retained.retain && retained.payload == b"kept");
        // One more is behind nothing: nobody has a second copy.
        source.send(&publish("many/x", 0, false, 0, None, b"the last"));
        everyone_reads(b"the last", 0);
        elapsed(start, "seven messages to the subscribers");
    }
}

/// A client publishes messages to many receivers without a pause, eight at a
/// time or the next one at each answer; or as many clients die together, each
/// with a Will to these receivers. Clients that connect, on disk more than one
/// commit of the store takes, and others that publish to one receiver, subscribe
/// or unsubscribe meanwhile, each without a pause too, wait for one of these
/// messages at most.
///
/// The test reads the answers of all on its own threads, which a busy machine
/// delays: it may see one more before the answer it waits for. In memory that is
/// rare, for the broker reads and answers nothing during such a message. On disk it
/// serves the others meanwhile and nothing bounds it but the machine: this test
/// says there that nobody waits for a line of them, and `runtime_tests::wide_turns`,
/// which holds the store, that it is one.
#[test]
fn a_flow_of_wide_messages_holds_nobody_for_more_than_one() {
    const MESSAGES: usize = 12;
    // Nearly as many as a broker keeps sessions by default: a message has to take
    // longer than the threads of this test are late, and nothing but the count of
    // these messages says how long an answer took.
    const RECEIVERS: usize = 4_000;
    // The clients that connect. In memory the others have the broker after a
    // message for as long as it took: few clients connect, for what they send has
    // to fit in that time.
    // Last, how many of these messages before an answer are too many.
    const STORES: [(&str, usize, usize); 3] =
        [("durable", 20, 3), ("log", 20, 3), ("volatile", 8, 2)];
    /// The others end when the messages do, a failure included.
    struct Ends<'a>(&'a std::sync::atomic::AtomicBool);
    impl Drop for Ends<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    for (mode, arriving, too_many) in STORES {
        let start = Instant::now();
        // Nobody reads the messages: the limit lets all of them wait.
        let room = 4 * RECEIVERS * MESSAGES;
        // A machine with much other work takes seconds for one of these messages.
        let lines = format!("mqttiumd_max_stored_messages {room}\nmqttiumd_connect_timeout 60\n");
        let connections = CONNECTIONS.to_string();
        let options = ["--storage-mode", mode, "--max-connections", &connections];
        let broker = Broker::configured(&lines, &options);
        matching_sessions(&broker, "flow", RECEIVERS - 1, "flow/#", "flow/+");
        matching_sessions(&broker, "few", 1, "few/#", "few/+");
        elapsed(start, &format!("{RECEIVERS} receivers"));
        // How many messages without an answer; `None` for the Wills.
        for window in [Some(8), Some(1), None] {
            let wills = if window.is_none() { MESSAGES } else { 0 };
            let will = Will {
                topic: "flow/x".into(),
                payload: b"to all".to_vec(),
                retain: false,
            };
            let mut dying = Vec::new();
            for index in 0..wills {
                let name = format!("dying-{index}");
                let mut client = Client::open(broker.addr, &name);
                let connack = client.connect(&connect(&name, true, 0, Some(&will)));
                assert_eq!(connack, (false, 0));
                dying.push(client);
            }
            let done = std::sync::atomic::AtomicBool::new(false);
            let waits = std::sync::Mutex::new(Vec::new());
            let without_pause = |what: &'static str, mut once: Box<dyn FnMut() + '_>| {
                while !done.load(Ordering::Acquire) {
                    let asked = Instant::now();
                    once();
                    let answered = Instant::now();
                    waits.lock().unwrap().push((what, asked, answered));
                }
            };
            let stored = std::thread::scope(|scope| {
                let ends = Ends(&done);
                let (without_pause, addr) = (&without_pause, broker.addr);
                let (mut source, _) = Client::session(addr, "source", true, 0);
                let (mut small, _) = Client::session(addr, "small", true, 0);
                let (mut changing, _) = Client::session(addr, "changing", true, 0);
                let message = |n: usize| {
                    let id = u16::try_from(n + 1).unwrap();
                    publish("flow/x", 1, false, id, None, b"to all")
                };
                if window.is_none() {
                    assert_eq!(source.subscribe(1, &[("flow/x", 0)]), vec![0]);
                    dying.into_iter().for_each(drop_transport);
                }
                for n in 0..window.unwrap_or(0) {
                    source.send(&message(n));
                }
                scope.spawn(move || {
                    without_pause(
                        "a small message",
                        Box::new(move || {
                            assert_eq!(small.publish1("few/x", false, 1, None, b"to two"), 0);
                        }),
                    );
                });
                scope.spawn(move || {
                    let mut subscribed = false;
                    without_pause(
                        "a change",
                        Box::new(move || {
                            if subscribed {
                                changing.unsubscribe(1, &["changing/x"]);
                            } else {
                                changing.subscribe(1, &[("changing/x", 1)]);
                            }
                            subscribed = !subscribed;
                        }),
                    );
                });
                for index in 0..arriving {
                    scope.spawn(move || {
                        without_pause(
                            "a CONNECT",
                            Box::new(move || {
                                let name = format!("arriving-{index}");
                                drop(Client::session(addr, &name, true, 0));
                            }),
                        );
                    });
                }
                let stored: Vec<Instant> = (0..MESSAGES)
                    .map(|n| {
                        let Some(window) = window else {
                            assert_eq!(source.next_message().payload, b"to all");
                            return Instant::now();
                        };
                        assert_eq!(accepted(ack_reason(&source.expect(0x40))), 0);
                        let stored = Instant::now();
                        if n + window < MESSAGES {
                            source.send(&message(n + window));
                        }
                        stored
                    })
                    .collect();
                drop(ends);
                stored
            });
            elapsed(start, &format!("{mode}: a flow of {window:?}"));
            let mut seen = std::collections::BTreeMap::new();
            for (what, asked, answered) in waits.into_inner().unwrap() {
                let during = |at: &&Instant| **at > asked && **at <= answered;
                *seen
                    .entry((what, stored.iter().filter(during).count()))
                    .or_insert(0) += 1;
            }
            eprintln!("wide messages before an answer: {seen:?}");
            // In memory, were the others to have no turn, one CONNECT in four would
            // see two.
            for what in ["a small message", "a change", "a CONNECT"] {
                let count = |from: usize| -> usize {
                    let of = seen.iter().filter(|((w, n), _)| *w == what && *n >= from);
                    of.map(|(_, answers)| answers).sum()
                };
                assert!(
                    count(too_many) * 20 <= count(0) * 3 + 20,
                    "{mode}, {window:?} at a time, {what}: {seen:?}"
                );
            }
        }
        // With nobody else, nothing but the loop itself brings the next one.
        let (mut source, _) = Client::session(broker.addr, "alone", true, 0);
        for id in 1..=3 {
            source.send(&publish("flow/x", 1, false, id, None, b"to all"));
        }
        for _ in 1..=3 {
            assert_eq!(accepted(ack_reason(&source.expect(0x40))), 0);
        }
    }
}

/// The broker is killed at several moments of a message to more receivers
/// than an ordinary command names: after the restart each of them has it or
/// none has, and each has it if the publisher was told.
#[test]
fn a_wide_message_is_whole_or_absent_after_a_kill() {
    for mode in ["durable", "log"] {
        let start = Instant::now();
        let mut broker = Broker::start(&["--storage-mode", mode]);
        matching_sessions(&broker, "many", MANY - 1, "many/#", "many/+");
        elapsed(start, "the subscribers");
        let mut told = Vec::new();
        for (number, before) in [0, 1, 2, 4, 8, 16, 32, 200].into_iter().enumerate() {
            let payload = format!("message {number}").into_bytes();
            let (mut source, _) = Client::session(broker.addr, "many-source", true, 0);
            source.send(&publish("many/x", 1, false, 1, None, &payload));
            std::thread::sleep(Duration::from_millis(before));
            broker = broker.restart();
            // What the broker had written before it was killed.
            if let Read1::Packet(first, body) = source.read_within(Duration::from_secs(5)) {
                assert_eq!((first, accepted(ack_reason(&body))), (0x40, 0));
                told.push(payload);
            }
        }
        let (mut source, _) = Client::session(broker.addr, "many-source", true, 0);
        assert_eq!(source.publish1("many/x", false, 1, None, b"the last"), 0);
        let received = std::sync::Mutex::new(std::collections::BTreeMap::new());
        let setup = Setup::begin(&broker);
        parallel(0..MANY, MAKERS, |index| {
            let (mut client, present) = setup.session(&format!("many-{index:04}"), false, KEEP);
            assert!(present);
            let mut messages = Vec::new();
            while messages.last().is_none_or(|last| last != b"the last") {
                messages.push(client.next_message().payload);
            }
            *received.lock().unwrap().entry(messages).or_insert(0usize) += 1;
        });
        setup.end();
        let received = received.into_inner().unwrap();
        assert_eq!(
            received.len(),
            1,
            "{mode}: messages, receivers {received:?}"
        );
        let (messages, _) = received.first_key_value().unwrap();
        for payload in &told {
            assert!(messages.contains(payload), "{mode}: the publisher was told");
        }
        eprintln!("{mode}: {} told, {} stored", told.len(), messages.len() - 1);
        elapsed(start, "eight kills");
    }
}

// -- 8. Retained Will at the retained and destination limits ---------------------

const PRESENCE: &str = "atelier/presence/status";

/// The retained inventory full: a retained Will that
/// replaces a held topic is admitted; one for a new topic stays pending
/// until a topic is cleared, then is admitted. With one destination
/// more than the limit a
/// retained Will stays pending (`fanout_capacity`) and leaves the retained
/// value as it was while other connections progress; when one destination
/// unsubscribes, the Will is admitted with as many targets as the limit and replaces the
/// retained value, which the destinations receive.
#[test]
fn a_retained_will_at_the_retained_and_destination_limits() {
    retained_will_at_the_limits(false);
}

/// The same, with the Will's ClientID reconnecting while its Will is
/// pending, first for the retained inventory, then for its destinations:
/// each reconnect waits without a CONNACK and is answered soon after the
/// clear or the unsubscription that releases the capacity, within the
/// CONNECT deadline.
#[test]
fn a_reconnect_waits_for_a_retained_will_at_the_retained_and_destination_limits() {
    retained_will_at_the_limits(true);
}

fn retained_will_at_the_limits(reconnect: bool) {
    let broker = Broker::with_receivers(FEW);
    let addr = broker.addr;
    let start = Instant::now();
    let (mut sensor, _) = Client::session(addr, "sensor", true, 0);
    let turn = fill_turn();
    let fill = sensor.publish1_each(&retained_items("fill", 0..FEW - 1), true, None);
    drop(turn);
    assert!(fill.iter().all(|&r| r == 0));
    assert_eq!(sensor.publish1(PRESENCE, true, 1, None, b"online"), 0);
    assert_eq!(
        sensor.publish1("fill/over", true, 1, None, b"x"),
        QUOTA_EXCEEDED,
        "the inventory is full"
    );
    elapsed(start, "the retained topics");
    let retained_will = |client: &str, topic: &str, payload: &[u8]| {
        let will = Will {
            topic: topic.into(),
            payload: payload.to_vec(),
            retain: true,
        };
        let mut c = Client::open(addr, client);
        assert_eq!(
            c.connect(&connect(client, true, 0, Some(&will))),
            (false, 0)
        );
        drop_transport(c);
    };
    let admissions = || broker.count(|e| kind(e) == "will_admitted");
    // A net replacement at capacity.
    retained_will("replacement", "fill/0001", b"changed");
    broker.wait_event(
        "the replacing Will's admission",
        Duration::from_secs(10),
        |e| kind(e) == "will_admitted",
    );
    // A new topic: pending until a slot is free.
    let mark = broker.mark();
    retained_will("extra", "fill/new", b"added");
    let deferred = broker.wait_event(
        "the new-topic Will's deferral",
        Duration::from_secs(10),
        |e| seq(e) > mark && kind(e) == "will_deferred",
    );
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        admissions(),
        1,
        "a retained Will over the inventory was admitted"
    );
    let replay = |filters: &[(&str, u8)], count: usize| -> Vec<(String, Vec<u8>)> {
        let (mut reader, _) = Client::session(addr, "replay-reader", true, 0);
        reader.subscribe(1, filters);
        let mut got: Vec<_> = (0..count)
            .map(|_| {
                let m = reader.next_message();
                assert!(m.retain);
                (m.topic, m.payload)
            })
            .collect();
        reader.silent_for(Duration::from_millis(200));
        reader.disconnect();
        got.sort();
        got
    };
    assert_eq!(
        replay(&[("fill/0001", 1), ("fill/new", 1)], 1),
        vec![("fill/0001".into(), b"changed".to_vec())]
    );
    let clear = |sensor: &mut Client| {
        assert_eq!(
            sensor.publish1("fill/0030", true, 2, None, b""),
            0,
            "clearing a topic"
        );
    };
    if reconnect {
        reconnect_waits_for_the_will(&broker, "extra", &mut sensor, clear, &deferred);
    } else {
        clear(&mut sensor);
        // The clear releases a retained topic: the Will is read again at
        // once (record 0071 as amended), not at its retry deadline (10 s).
        broker.wait_event(
            "the new-topic Will's admission",
            Duration::from_secs(5),
            |e| seq(e) > mark && kind(e) == "will_admitted",
        );
    }
    assert_eq!(
        replay(&[("fill/new", 1)], 1),
        vec![("fill/new".into(), b"added".to_vec())]
    );
    // Destinations of the presence topic, through three literals.
    let filters = [PRESENCE, "atelier/+/status", "atelier/#"];
    let setup = Setup::begin(&broker);
    parallel(0..FEW + 1, MAKERS, |index| {
        let filter = if index == FEW {
            "atelier/+/status"
        } else {
            filters[index % 3]
        };
        // Retain Handling 2: no replay at subscription.
        setup.offline_subscriber(&format!("pt-{index:04}"), &[(filter, 0x21)]);
    });
    setup.end();
    elapsed(start, "the destinations");
    let mark = broker.mark();
    let presence = Will {
        topic: PRESENCE.into(),
        payload: b"offline".to_vec(),
        retain: true,
    };
    let mut dying = Client::open(addr, "presence");
    assert_eq!(
        dying.connect(&connect("presence", true, 0, Some(&presence))),
        (false, 0)
    );
    drop_transport(dying);
    let deferred = broker.wait_event(
        "the presence Will's deferral",
        Duration::from_secs(10),
        |e| seq(e) > mark && kind(e) == "will_deferred" && detail(e, "code") == "fanout_capacity",
    );
    assert_eq!(
        replay(&[(PRESENCE, 1)], 1),
        vec![(PRESENCE.into(), b"online".to_vec())]
    );
    let (mut leaving, _) = Client::session(addr, &format!("pt-{FEW:04}"), false, KEEP);
    let admitted = if reconnect {
        let unsubscribe = |_: &mut Client| {
            assert_eq!(leaving.unsubscribe(2, &["atelier/+/status"]), vec![0]);
        };
        reconnect_waits_for_the_will(&broker, "presence", &mut sensor, unsubscribe, &deferred)
    } else {
        sensor.ping();
        assert_eq!(leaving.unsubscribe(2, &["atelier/+/status"]), vec![0]);
        let admitted = broker.wait_event(
            "the presence Will's admission",
            Duration::from_secs(10),
            |e| seq(e) > seq(&deferred) && kind(e) == "will_admitted",
        );
        leaving.disconnect();
        admitted
    };
    assert_eq!(
        number(detail(&admitted, "targets")),
        Some(FEW as u64),
        "{admitted}"
    );
    assert_eq!(
        replay(&[(PRESENCE, 1)], 1),
        vec![(PRESENCE.into(), b"offline".to_vec())]
    );
    let (mut target, _) = Client::session(addr, "pt-0000", false, KEEP);
    let m = target.next_message();
    assert_eq!(
        (m.topic.as_str(), m.payload.as_slice()),
        (PRESENCE, &b"offline"[..])
    );
    target.disconnect();
    elapsed(start, "retained will");
}

/// The reconnect of a retained Will's ClientID while the Will is pending
/// for a capacity (the retained inventory or its destinations): it waits
/// (`will_connect_deferred`, no CONNACK) while other connections progress,
/// within the CONNECT deadline (3 s; a deferred CONNECT that outlives it is
/// closed, `docs/product-tcp.md`); when `release` frees the capacity (a
/// cleared topic, one destination less), the Will is admitted, then the
/// reconnect is answered. The Will's admission record.
fn reconnect_waits_for_the_will(
    broker: &Broker,
    client_id: &str,
    sensor: &mut Client,
    release: impl FnOnce(&mut Client),
    deferred: &Value,
) -> Value {
    let addr = broker.addr;
    let mut reconnect = Client::open(addr, &format!("{client_id}-reconnect"));
    reconnect.send(&connect(client_id, true, 0, None));
    sensor.ping();
    assert_eq!(
        sensor.publish1("independent/heartbeat", false, 3, None, b"independent"),
        0
    );
    assert_eq!(
        reconnect.read_within(Duration::from_millis(300)),
        Read1::Silent,
        "the reconnect overtook the pending Will"
    );
    // The capacity released: the Will is admitted, then the reconnect.
    release(sensor);
    let released = Instant::now();
    let answer = reconnect.read_within(Duration::from_secs(5));
    let answered = released.elapsed();
    let barrier = broker.wait_event("the deferred CONNECT", Duration::from_secs(10), |e| {
        seq(e) > seq(deferred) && kind(e) == "will_connect_deferred"
    });
    let admitted = broker.wait_event("the Will's admission", Duration::from_secs(20), |e| {
        seq(e) > seq(deferred) && kind(e) == "will_admitted"
    });
    let after = broker.events_after(seq(&barrier));
    let closed = after
        .iter()
        .find(|e| kind(e) == "connection_closed" && e["connection"] == barrier["connection"]);
    let commit = after.iter().find(|e| kind(e) == "will_commit_observed");
    assert!(
        matches!(&answer, Read1::Packet(0x20, body) if body[..2] == [0, 0]),
        "the reconnect waiting for the Will was answered {answer:?} {answered:?} after the release; \
         the Will was admitted at record {}; the waiting connection's close: {closed:?}; \
         the Will's commit: {commit:?}",
        seq(&admitted)
    );
    assert!(seq(&barrier) < seq(&admitted));
    reconnect.disconnect();
    admitted
}

// -- 2. Receipts ------------------------------------------------------------------

/// `count` replacements of one subscription, eight SUBSCRIBEs in flight,
/// the granted QoS alternating every 1,024: each SUBACK must grant it.
fn replace_subscription(client: &mut Client, count: usize) {
    let mut done = 0;
    while done < count {
        let n = (count - done).min(8);
        let mut bytes = Vec::new();
        for k in 0..n {
            let qos = u8::try_from(((done + k) / 1_024) % 2).unwrap();
            bytes.extend(subscribe(
                u16::try_from(k + 1).unwrap(),
                &[("receipt/live", qos)],
            ));
        }
        client.send(&bytes);
        for k in 0..n {
            let qos = u8::try_from(((done + k) / 1_024) % 2).unwrap();
            let body = client.expect(0x90);
            assert_eq!(&body[..2], &u16::try_from(k + 1).unwrap().to_be_bytes());
            assert_eq!(body[3..], [qos], "replacement {}: SUBACK", done + k + 1);
        }
        done += n;
    }
}

/// Sessions that replace their subscription at once: their commands share
/// the store's transactions.
const REPLACERS: usize = 8;

/// `total` replacements spread over `REPLACERS` sessions
/// `receipt-{index}`, each SUBACK granting what was asked; then a PINGREQ
/// of each is answered.
fn replacements(addr: SocketAddr, total: usize) {
    std::thread::scope(|scope| {
        for index in 0..REPLACERS {
            scope.spawn(move || {
                let (mut client, _) =
                    Client::session(addr, &format!("receipt-{index}"), false, KEEP);
                let share = total / REPLACERS + usize::from(index < total % REPLACERS);
                replace_subscription(&mut client, share);
                client.ping();
            });
        }
    });
}

/// More business operations than the broker has receipt slots (65,536):
/// 65,537 replacements of a subscription, each answered with the QoS it
/// asks for (none refused or left unanswered at the former ceiling); the
/// receipts are collected as the operations end, and after a kill the same
/// store serves the next replacements.
#[test]
#[ignore = "on demand: 65,537 durable operations take about four minutes on the reference machine"]
fn receipts_beyond_their_slot_count() {
    let broker = Broker::start(&["--event-level", "ops"]);
    let start = Instant::now();
    replacements(broker.addr, RECEIPT_SLOTS + 1);
    elapsed(start, "65,537 replacements");
    let broker = broker.restart();
    let (mut client, present) = Client::session(broker.addr, "receipt-0", false, KEEP);
    assert!(present);
    replace_subscription(&mut client, 8);
    client.disconnect();
    elapsed(start, "receipts");
}

/// The live window: four times the slot count of business operations
/// (262,145 replacements, with no restart), each answered; collection
/// keeps up: receipts are collected in many cycles, and the broker still
/// answers at the end. Several minutes: on demand.
#[test]
#[ignore = "on demand: 262,145 durable operations take several minutes"]
fn receipts_live_window_over_four_slot_counts() {
    let broker = Broker::start(&["--event-level", "ops"]);
    let start = Instant::now();
    replacements(broker.addr, 4 * RECEIPT_SLOTS + 1);
    elapsed(start, "262,145 replacements");
    // At the production event level, collections are counted in the
    // periodic `counters` records.
    std::thread::sleep(Duration::from_secs(2));
    let cycles: u64 = broker
        .events()
        .iter()
        .filter(|e| kind(e) == "counters")
        .filter_map(|e| number(&e["details"]["counts"]["receipt_collection_applied"]))
        .sum();
    assert!(
        cycles >= 4,
        "{cycles} collection cycles over four slot counts"
    );
    replacements(broker.addr, 8 * REPLACERS);
}

// -- 6. Output pressure ------------------------------------------------------------

/// A wildcard subscriber that does not read (two overlapping filters, one
/// delivery each) under a burst of large QoS 0 publications: its own
/// deliveries are dropped (`output_saturated` once its window of 224 and
/// the 1,024 deliveries it may keep waiting are used, or `write_failed`
/// when its write deadline ends first) while an independent destination
/// receives, PINGREQs are answered, and nothing durable is created. Once
/// it reads again, or connects again, it is served again. The window and
/// the waiting bound at the production constants are the core's tests
/// (`owner/tests.rs`, `product_qos0_*`).
#[test]
fn output_pressure_on_a_wildcard_destination() {
    let broker = Broker::start(&[]);
    let addr = broker.addr;
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(1024).unwrap();
    socket.connect(&addr.into()).unwrap();
    let stream: TcpStream = socket.into();
    let writer = stream.try_clone().unwrap();
    let mut slow = Client {
        reader: BufReader::new(stream),
        writer,
        name: "slow".into(),
    };
    assert_eq!(
        slow.connect(&connect("pressure-slow", true, 0, None)),
        (false, 0)
    );
    assert_eq!(
        slow.subscribe(1, &[("pressure/slow/#", 0), ("pressure/slow/value", 0)]),
        vec![0, 0]
    );
    let (mut independent, _) = Client::session(addr, "pressure-independent", true, 0);
    assert_eq!(
        independent.subscribe(1, &[("pressure/control/+", 0)]),
        vec![0]
    );
    let (mut source, _) = Client::session(addr, "pressure-source", true, 0);
    let mark = broker.mark();
    let pressured = |e: &Value| {
        seq(e) > mark
            && kind(e) == "qos0_dropped"
            && (detail(e, "reason") == "output_saturated" || detail(e, "reason") == "write_failed")
    };
    let filler = vec![b's'; 32_768];
    let mut sent = 0;
    while sent < 4_096 && broker.count(pressured) == 0 {
        let mut burst = Vec::new();
        for _ in 0..64 {
            let mut payload = format!("{sent:08}").into_bytes();
            payload.extend_from_slice(&filler[8..]);
            burst.extend(publish("pressure/slow/value", 0, false, 0, None, &payload));
            sent += 1;
        }
        source.send(&burst);
    }
    let first = broker.wait_event("output pressure", Duration::from_secs(10), pressured);
    eprintln!("pressure after {sent} publications: {first}");
    source.ping();
    source.send(&publish(
        "pressure/control/value",
        0,
        false,
        0,
        None,
        b"independent-1",
    ));
    let m = independent.next_message();
    assert_eq!(
        m.payload, b"independent-1",
        "the independent destination was blocked"
    );
    independent.ping();
    source.ping();
    let durable = broker.count(|e| {
        seq(e) > mark && kind(e) == "command_submitted" && e["command_kind"] == "Admission"
    });
    assert_eq!(durable, 0, "volatile pressure created durable work");
    // The slow destination is served again: it drains what reached it,
    // then receives a new publication, on its connection or, when its
    // write deadline closed it, on a new one.
    let drained = loop {
        match slow.read_within(Duration::from_millis(500)) {
            Read1::Packet(..) => {}
            Read1::Silent => break true,
            Read1::Closed => break false,
        }
    };
    eprintln!("slow connection kept: {drained}");
    let mut slow = if drained {
        slow
    } else {
        drop(slow);
        let (mut again, _) = Client::session(addr, "pressure-slow", true, 0);
        assert_eq!(again.subscribe(1, &[("pressure/slow/#", 0)]), vec![0]);
        again
    };
    source.send(&publish(
        "pressure/slow/value",
        0,
        false,
        0,
        None,
        b"after-pressure",
    ));
    let m = slow.next_message();
    assert_eq!(m.payload, b"after-pressure");
}

// -- 7. TLS: the handshake limit and the connection limit ------------------------

mod tls {
    use super::*;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use std::sync::Arc;

    pub struct Pki {
        pub dir: PathBuf,
        /// The sensor's certificate.
        pub config: Arc<rustls::ClientConfig>,
        /// The dashboard's certificate, granted `dashboard` and
        /// `dashboard-check`.
        pub dashboard: Arc<rustls::ClientConfig>,
    }

    /// Credentials made by the repository's demonstration PKI, the
    /// sensor's certificate granted `client_ids`.
    pub fn pki(dir: &std::path::Path, client_ids: &[String]) -> Pki {
        let pki = dir.join("pki");
        let script =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pki/demo-pki.py");
        let made = std::process::Command::new("python3")
            .arg(&script)
            .arg(&pki)
            .stdout(Stdio::null())
            .status()
            .expect("python3 runs the demonstration PKI");
        assert!(made.success());
        let path = pki.join("identities.json");
        let mut policy: Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        policy["principals"][0]["client_ids"] = Value::from(client_ids.to_vec());
        std::fs::write(&path, serde_json::to_string_pretty(&policy).unwrap()).unwrap();
        let pem = |name: &str| BufReader::new(std::fs::File::open(pki.join(name)).unwrap());
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut pem("ca.crt")) {
            roots.add(cert.unwrap()).unwrap();
        }
        let config = |name: &str| {
            let certs: Vec<CertificateDer<'static>> =
                rustls_pemfile::certs(&mut pem(&format!("{name}.crt")))
                    .map(Result::unwrap)
                    .collect();
            let key: PrivateKeyDer<'static> =
                rustls_pemfile::private_key(&mut pem(&format!("{name}.key")))
                    .unwrap()
                    .unwrap();
            let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(certs, key)
            .unwrap();
            Arc::new(config)
        };
        Pki {
            config: config("sensor"),
            dashboard: config("dashboard"),
            dir: pki,
        }
    }

    pub fn args(pki: &Pki) -> Vec<String> {
        let path = |name: &str| pki.dir.join(name).to_str().unwrap().to_owned();
        vec![
            "--tls-cert".into(),
            path("server.crt"),
            "--tls-key".into(),
            path("server.key"),
            "--client-ca".into(),
            path("ca.crt"),
            "--identities".into(),
            path("identities.json"),
        ]
    }

    /// A broker of these credentials whose configuration file has `lines`.
    pub fn broker(pki: &Pki, lines: &str) -> Broker {
        broker_with(pki, lines, &[])
    }

    pub fn broker_with(pki: &Pki, lines: &str, extra: &[&str]) -> Broker {
        let file = pki.dir.join("mosquitto.conf");
        std::fs::write(&file, format!("allow_anonymous false\n{lines}")).unwrap();
        let mut args = args(pki);
        args.extend(["-c".to_owned(), file.to_str().unwrap().to_owned()]);
        args.extend(extra.iter().map(|&arg| arg.to_owned()));
        Broker::start(&args.iter().map(String::as_str).collect::<Vec<_>>())
    }

    pub struct TlsClient {
        stream: rustls::StreamOwned<rustls::ClientConnection, TcpStream>,
    }

    impl TlsClient {
        /// A TCP connection and a complete TLS 1.3 handshake, or `None`
        /// when the broker ends the connection first.
        pub fn open(addr: SocketAddr, pki: &Pki) -> Option<Self> {
            Self::open_as(addr, &pki.config)
        }

        pub fn open_as(addr: SocketAddr, config: &Arc<rustls::ClientConfig>) -> Option<Self> {
            Self::open_on(TcpStream::connect(addr).ok()?, config)
        }

        pub fn open_on(tcp: TcpStream, config: &Arc<rustls::ClientConfig>) -> Option<Self> {
            tcp.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            let name = ServerName::try_from("127.0.0.1").unwrap();
            let connection = rustls::ClientConnection::new(config.clone(), name).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, tcp);
            while stream.conn.is_handshaking() {
                stream.conn.complete_io(&mut stream.sock).ok()?;
            }
            Some(Self { stream })
        }

        pub fn send(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).unwrap();
            self.stream.flush().unwrap();
        }

        /// The records of `bytes`, which `send_sealed` sends in any pieces.
        pub fn seal(&mut self, bytes: &[u8]) -> Vec<u8> {
            self.stream.conn.writer().write_all(bytes).unwrap();
            let mut records = Vec::new();
            while self.stream.conn.wants_write() {
                self.stream.conn.write_tls(&mut records).unwrap();
            }
            records
        }

        pub fn send_sealed(&mut self, bytes: &[u8]) -> std::io::Result<()> {
            self.stream.sock.write_all(bytes)
        }

        /// Whether the broker ends the connection within `time`.
        pub fn ends_within(&mut self, time: Duration) -> bool {
            self.stream.sock.set_read_timeout(Some(time)).unwrap();
            loop {
                match self.stream.read(&mut [0u8; 64]) {
                    Ok(0) => return true,
                    Ok(_) => {}
                    Err(error) => {
                        return !matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        );
                    }
                }
            }
        }

        pub fn read(&mut self) -> Option<(u8, Vec<u8>)> {
            let mut first = [0u8; 1];
            self.stream.read_exact(&mut first).ok()?;
            let (mut length, mut shift) = (0usize, 0);
            loop {
                let mut byte = [0u8; 1];
                self.stream.read_exact(&mut byte).ok()?;
                length |= usize::from(byte[0] & 0x7f) << shift;
                shift += 7;
                if byte[0] & 0x80 == 0 {
                    break;
                }
            }
            let mut body = vec![0u8; length];
            self.stream.read_exact(&mut body).ok()?;
            Some((first[0], body))
        }

        /// CONNECT (Clean Start, expiry 0): the CONNACK reason code.
        pub fn connect(&mut self, client_id: &str) -> u8 {
            self.try_connect(client_id).expect("CONNACK")
        }

        /// `connect`, or `None` when the broker ends the connection
        /// without a CONNACK.
        pub fn try_connect(&mut self, client_id: &str) -> Option<u8> {
            self.send(&connect(client_id, true, 0, None));
            let (first, body) = self.read()?;
            assert_eq!(first, 0x20);
            Some(body[1])
        }

        pub fn ping(&mut self) {
            self.send(&PINGREQ);
            assert_eq!(self.read(), Some((0xd0, vec![])));
        }

        pub fn disconnect(mut self) {
            self.send(&DISCONNECT);
            assert_eq!(self.read(), None);
        }
    }

    /// A client that sends its ClientHello and nothing more.
    pub fn stalled(addr: SocketAddr, pki: &Pki) -> TcpStream {
        let mut tcp = TcpStream::connect(addr).unwrap();
        let name = ServerName::try_from("127.0.0.1").unwrap();
        let mut connection = rustls::ClientConnection::new(pki.config.clone(), name).unwrap();
        while connection.wants_write() {
            connection.write_tls(&mut tcp).unwrap();
        }
        tcp
    }

    /// Waits until a `stalled` client holds a place: the broker has answered
    /// its ClientHello. The answer is not read.
    pub fn placed(stalled: &TcpStream) {
        stalled
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(stalled.peek(&mut [0]).unwrap(), 1);
    }

    /// Whether the broker ends a TCP connection, what it sent before read
    /// and left aside: end of stream or a reset within `limit`.
    pub fn ended_within(stream: &mut TcpStream, limit: Duration) -> bool {
        stream.set_read_timeout(Some(limit)).unwrap();
        let mut bytes = [0u8; 4096];
        loop {
            match stream.read(&mut bytes) {
                Ok(0) => return true,
                Ok(_) => {}
                Err(e) => {
                    return !matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
                }
            }
        }
    }
}

/// The rules of a client apply to each filter of a SUBSCRIBE, whatever their
/// number, and the journal says it once. An UNSUBSCRIBE with a filter that the
/// client may not use is refused whole, wherever that filter stands: nothing
/// before it is removed.
#[test]
fn the_rules_of_a_client_apply_to_every_filter_of_a_long_request() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-rules-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let pki = tls::pki(&dir, &["sensor".to_owned()]);
    let args = tls::args(&pki);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let broker = Broker::start(&args);
    // It may read under `atelier`, the sensor may publish this topic.
    let topic = "atelier/capteur-1";
    let mut dashboard = tls::TlsClient::open_as(broker.addr, &pki.dashboard).expect("handshake");
    dashboard.send(&connect("dashboard", true, 600, None));
    let (first, connack) = dashboard.read().expect("CONNACK");
    assert_eq!((first, connack[1]), (0x20, 0));

    let mut names: Vec<String> = (0..20).map(|i| format!("atelier/{i}")).collect();
    let mut codes = [0; 20];
    names[0] = topic.to_owned();
    for i in [2, 9, 19] {
        (names[i], codes[i]) = (format!("other/{i}"), 0x87);
    }
    (names[12], codes[12]) = (format!("atelier/{}", "f".repeat(2_000)), 0x97);
    let filters: Vec<_> = names.iter().map(|name| (name.as_str(), 0)).collect();
    dashboard.send(&subscribe(1, &filters));
    let (first, suback) = dashboard.read().expect("SUBACK");
    assert_eq!((first, &suback[3..]), (0x90, &codes[..]));
    let refused = || broker.count(|e| kind(e) == "authorization_refused");
    let start = Instant::now();
    while refused() == 0 && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(refused(), 1);

    let mut names: Vec<String> = (0..11).map(|i| format!("atelier/{i}")).collect();
    names[0] = topic.to_owned();
    names[10] = "other/2".to_owned();
    let filters: Vec<_> = names.iter().map(String::as_str).collect();
    dashboard.send(&unsubscribe(2, &filters));
    assert_eq!(dashboard.read(), Some((0xe0, vec![0x87, 0])));
    assert_eq!(dashboard.read(), None);

    let mut dashboard = tls::TlsClient::open_as(broker.addr, &pki.dashboard).expect("handshake");
    dashboard.send(&connect("dashboard", false, 0, None));
    let (first, connack) = dashboard.read().expect("CONNACK");
    assert_eq!((first, &connack[..2]), (0x20, &[1, 0][..]));
    let mut sensor = tls::TlsClient::open(broker.addr, &pki).expect("handshake");
    assert_eq!(sensor.connect("sensor"), 0);
    sensor.send(&publish(topic, 0, false, 0, None, b"kept"));
    let (first, body) = dashboard.read().expect("PUBLISH");
    assert_eq!(first, 0x30);
    assert!(body.ends_with(b"kept"));
    drop(broker);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The TLS handshake limit, 64 connections authenticating at once here: with
/// 63 clients that sent their ClientHello and nothing more, a 64th
/// completes its handshake and is served; with 64 such clients, the next one
/// is accepted at once and waits for a place, while the established
/// connections are served; when one of the 64 leaves, its handshake
/// completes. The handshake deadline ends the others
/// (`tls_handshake_deadline`), and a handshake succeeds again. Nothing is
/// refused.
#[test]
fn the_tls_handshake_limit() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ids: Vec<String> = (0..4).map(|i| format!("t{i:04}")).collect();
    let pki = tls::pki(&dir, &ids);
    let broker = tls::broker(
        &pki,
        &format!(
            "mqttiumd_tls_max_handshakes {TLS_HANDSHAKES}\nmqttiumd_tls_handshake_timeout {}\n",
            HANDSHAKE_TIMEOUT.as_secs()
        ),
    );
    let addr = broker.addr;
    let mut control = tls::TlsClient::open(addr, &pki).expect("handshake");
    assert_eq!(control.connect("t0000"), 0);
    let reaped = || {
        broker.count(|e| {
            kind(e) == "connection_closed" && detail(e, "code") == "tls_handshake_deadline"
        })
    };
    let wait_reaped = |n: usize| {
        let start = Instant::now();
        while reaped() < n {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{} of {n} stalled handshakes reaped",
                reaped()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    // 63 handshakes stall: the 64th is admitted and served.
    let stalled: Vec<TcpStream> = (0..TLS_HANDSHAKES - 1)
        .map(|_| tls::stalled(addr, &pki))
        .collect();
    let mut last = tls::TlsClient::open(addr, &pki).expect("the 64th handshake");
    assert_eq!(last.connect("t0001"), 0);
    last.ping();
    wait_reaped(TLS_HANDSHAKES - 1);
    drop(stalled);
    // 64 stall: the 65th is accepted and waits for a place, while the
    // established connections are served; when one leaves, its handshake
    // completes.
    let (mark, started) = (broker.mark(), Instant::now());
    let since_mark = |name: &str| {
        let events = broker.events_after(mark);
        events.iter().filter(|e| kind(e) == name).count()
    };
    let leaving = tls::stalled(addr, &pki);
    let (placed, places) = std::sync::mpsc::channel();
    let staying: Vec<_> = (1..TLS_HANDSHAKES)
        .map(|_| {
            let (mut client, placed) = (tls::stalled(addr, &pki), placed.clone());
            std::thread::spawn(move || {
                tls::placed(&client);
                let since = Instant::now();
                placed.send(()).unwrap();
                assert!(tls::ended_within(&mut client, Duration::from_secs(30)));
                since.elapsed()
            })
        })
        .collect();
    drop(placed);
    // One that comes right behind them may be seen before the last of them.
    tls::placed(&leaving);
    for _ in &staying {
        places.recv().expect("a stalled client got no place");
    }
    std::thread::scope(|scope| {
        let over = scope.spawn(|| {
            let mut over = tls::TlsClient::open(addr, &pki).expect("the 65th handshake");
            let since = Instant::now();
            assert_eq!(over.connect("t0002"), 0);
            over.ping();
            since
        });
        control.ping();
        last.ping();
        while since_mark("connection_opened") <= TLS_HANDSHAKES {
            let waited = started.elapsed();
            assert!(waited < Duration::from_secs(30), "the 65th is not accepted");
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::sleep(Duration::from_millis(300));
        // A place frees when this one leaves, or, on a slow machine, when the
        // first of the 64 reaches its deadline, two seconds at least from
        // `started`.
        let frees = Instant::now().min(started + HANDSHAKE_TIMEOUT);
        drop(leaving);
        assert!(
            over.join().unwrap() >= frees,
            "a 65th handshake took a place while 64 were in progress"
        );
    });
    let authenticated = recorded::recorded("the 65th handshake", || {
        Some(since_mark("tls_authenticated")).filter(|count| *count >= 1)
    });
    assert_eq!(authenticated, 1);
    assert_eq!(since_mark("connection_refused"), 0);
    // Each of the others is closed at its deadline, from its own place; a
    // handshake succeeds again.
    for client in staying {
        let held = client.join().unwrap();
        assert!(
            held > HANDSHAKE_TIMEOUT / 2 && held < HANDSHAKE_TIMEOUT * 3 / 2,
            "closed {held:?} after it got its place"
        );
    }
    let mut again = tls::TlsClient::open(addr, &pki).expect("a handshake after the reaping");
    assert_eq!(again.connect("t0003"), 0);
    again.ping();
    control.ping();
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A TLS client that reads nothing for a second and a half, owed messages
/// with a lifetime of an hour, gets them all: the message whose first byte
/// finds the socket full waits, and its lifetime is the one left when that
/// byte leaves. Segments of 1,448 bytes as on a network, and records of a
/// half, one and two of them, so that a record fills the socket exactly.
#[test]
fn a_message_with_a_lifetime_waits_for_a_slow_tls_client() {
    const COUNT: usize = 250;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let pki = tls::pki(&dir, &["capteur-1".to_owned()]);
    let args = tls::args(&pki);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let broker = Broker::start(&args);
    let mut source = tls::TlsClient::open(broker.addr, &pki).unwrap();
    assert_eq!(source.connect("capteur-1"), 0);
    for record in [718, 1_436, 2_872] {
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(4 << 10).unwrap();
        socket.set_tcp_mss(1_448).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        let mut slow = tls::TlsClient::open_on(socket.into(), &pki.dashboard).unwrap();
        assert_eq!(slow.connect("dashboard"), 0);
        slow.send(&subscribe(1, &[("atelier/#", 1)]));
        assert_eq!(slow.read().unwrap().0, 0x90);
        // The record, the PUBLISH and its topic take 57 bytes.
        let payload = vec![b'x'; record - 57];
        let topic = "atelier/capteur-1/etat";
        for id in 1..=COUNT as u16 {
            source.send(&publish(topic, 1, false, id, Some(3_600), &payload));
            assert_eq!(source.read().unwrap().0, 0x40);
        }
        std::thread::sleep(Duration::from_millis(1_500));
        let left: Vec<u32> = (0..COUNT)
            .map_while(|_| slow.read())
            .map(|(first, body)| {
                assert_eq!(first, 0x32);
                // Topic, packet identifier, length and name of the property.
                let at = 2 + topic.len() + 2 + 2;
                u32::from_be_bytes(body[at..at + 4].try_into().unwrap())
            })
            .collect();
        assert_eq!(left.len(), COUNT, "records of {record}: {left:?}");
        assert!(left[COUNT - 1] < 3_600, "records of {record}: {left:?}");
        slow.disconnect();
    }
}

/// The connection limit on the TLS listener: as many mTLS connections, each
/// with a session of its own, are all served; the next TCP connection is refused (`connection_refused`,
/// `connection_limit`) while the held ones are served; when one ends, a
/// new one is served, and the next is refused again.
#[test]
fn the_tls_connection_limit() {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    // Two are the dashboard's, the others the sensor's.
    let mut ids: Vec<String> = (0..FEW - 2).map(|i| format!("t{i:04}")).collect();
    let pki = tls::pki(&dir, &ids);
    ids.extend(["dashboard".to_owned(), "dashboard-check".to_owned()]);
    let args = tls::args(&pki);
    let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
    let most = FEW.to_string();
    args.extend(["--max-connections", &most]);
    let broker = Broker::start(&args);
    let addr = broker.addr;
    let start = Instant::now();
    let setup = Setup::begin(&broker);
    let held: Vec<tls::TlsClient> = std::thread::scope(|scope| {
        let makers: Vec<_> = (0..8)
            .map(|maker| {
                let (pki, ids, setup) = (&pki, &ids, &setup);
                scope.spawn(move || {
                    (maker..FEW)
                        .step_by(8)
                        .map(|index| {
                            let config = if index >= FEW - 2 {
                                &pki.dashboard
                            } else {
                                &pki.config
                            };
                            // A CONNECT closed or answered busy at its
                            // deadline is made again on a new connection
                            // (`Setup`).
                            loop {
                                let mut client =
                                    tls::TlsClient::open_as(addr, config).expect("handshake");
                                match client.try_connect(&ids[index]) {
                                    Some(0x89) => {
                                        setup.busy.fetch_add(1, Ordering::Relaxed);
                                    }
                                    Some(code) => {
                                        assert_eq!(code, 0, "{}", ids[index]);
                                        break (index, client);
                                    }
                                    None => setup.made_again(),
                                }
                            }
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all: Vec<_> = makers.into_iter().flat_map(|m| m.join().unwrap()).collect();
        all.sort_by_key(|(index, _)| *index);
        all.into_iter().map(|(_, client)| client).collect()
    });
    setup.end();
    elapsed(start, "the mTLS connections");
    let mut held = held;
    let refused = |broker: &Broker| {
        let mark = broker.mark();
        let mut over = TcpStream::connect(addr).unwrap();
        assert!(
            tls::ended_within(&mut over, Duration::from_secs(2)),
            "a connection over the limit was kept"
        );
        let refusal = broker.wait_event("the refusal", Duration::from_secs(5), |e| {
            seq(e) > mark && kind(e) == "connection_refused"
        });
        assert_eq!(detail(&refusal, "code"), "connection_limit", "{refusal}");
    };
    refused(&broker);
    held[0].ping();
    held[FEW - 1].ping();
    // One ends: one fits again, then none.
    let mark = broker.mark();
    held.remove(0).disconnect();
    broker.wait_event(
        "the end of a held connection",
        Duration::from_secs(10),
        |e| seq(e) > mark && kind(e) == "connection_closed",
    );
    let mut tries = 0;
    let mut replacement = loop {
        if let Some(mut client) = tls::TlsClient::open(addr, &pki) {
            assert_eq!(client.connect("t0000"), 0);
            break client;
        }
        tries += 1;
        assert!(tries < 50, "the released connection never became usable");
        std::thread::sleep(Duration::from_millis(100));
    };
    replacement.ping();
    refused(&broker);
    held[0].ping();
    elapsed(start, "TLS connection limit");
    drop(held);
    drop(replacement);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Three TLS clients take nothing of what they are sent, and the message of
/// another needs the room of two of them. One sends a long record meanwhile,
/// 2 KiB per second: it is not silent, and stays. The two that are closed send
/// nothing, and 200 bytes of their record per second.
#[test]
fn a_tls_client_that_sends_a_long_record_slowly_is_not_silent() {
    const TOPIC: &str = "atelier/capteur-1/command";
    const PAUSE: Duration = Duration::from_millis(250);
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ids = ["silent", "little", "sender", "other", "source"].map(str::to_owned);
    let pki = tls::pki(&dir, &ids);
    // 2 MiB for the stored messages: three of `all`, or one and that of `other`.
    let broker = tls::broker(&pki, "mqttiumd_transit_messages_limit 6M\n");
    let secured = || {
        let tcp = TcpStream::connect(broker.addr).unwrap();
        // Small, so that the sockets hold less than what is sent.
        let socket = socket2::SockRef::from(&tcp);
        socket.set_recv_buffer_size(65_536).unwrap();
        tls::TlsClient::open_on(tcp, &pki.config).unwrap()
    };
    let enter = |mut client: tls::TlsClient, id: &str, expiry: u32| {
        client.send(&connect(id, expiry == 0, expiry, None));
        assert_eq!(client.read().expect("CONNACK").0, 0x20);
        client
    };
    let open = |id: &str, expiry: u32| enter(secured(), id, expiry);
    let subscribed = |id: &str, expiry: u32, topic: &str| {
        let mut client = open(id, expiry);
        client.send(&subscribe(1, &[(&format!("{TOPIC}/{topic}"), 1)]));
        assert_eq!(client.read().expect("SUBACK").0, 0x90);
        client
    };
    subscribed("other", 3_600, "other").disconnect();
    let silent = subscribed("silent", 3_600, "all");
    let mut little = subscribed("little", 3_600, "all");
    let mut sender = subscribed("sender", 3_600, "all");
    let mut source = open("source", 0);
    for id in 1..=13 {
        let (topic, length) = if id == 13 {
            ("other", 1_000_000)
        } else {
            ("all", 620_000)
        };
        let topic = format!("{TOPIC}/{topic}");
        source.send(&publish(&topic, 1, false, id, None, &vec![b'x'; length]));
        assert_eq!(source.read().expect("PUBACK").0, 0x40);
    }

    let message = publish("atelier/capteur-1/etat", 1, false, 1, None, &[b'x'; 20_000]);
    let (sent, few) = (sender.seal(&message), little.seal(&message));
    let (first, rest) = sent.split_at(16 * 1024 + 22);
    // Its handshake can be long on a machine that is busy.
    let other = secured();
    std::thread::scope(|scope| {
        let other = scope.spawn(|| {
            let mut other = enter(other, "other", 3_600);
            let first = other.read().expect("its message");
            assert_eq!(first.0, 0x32);
        });
        // Eight seconds for a record: the second client is closed after four, a
        // little later on a machine that is busy.
        for (part, few) in first.chunks(first.len().div_ceil(32)).zip(few.chunks(50)) {
            sender.send_sealed(part).expect("closed while it sends");
            // This one is closed on the way.
            let _ = little.send_sealed(few);
            std::thread::sleep(PAUSE);
        }
        other.join().unwrap();
    });
    sender.send_sealed(rest).expect("closed while it sends");
    while sender.read().expect("closed while it sends").0 != 0x40 {}
    let closed = recorded::recorded("the end of the two silent clients", || {
        let closed = broker.count(|event| {
            kind(event) == "connection_closed" && detail(event, "code") == "write_room_needed"
        });
        (closed >= 2).then_some(closed)
    });
    assert_eq!(closed, 2, "the two silent clients");
    drop((silent, little, sender, source, broker));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Clients begin a long TLS record and never end it: what the broker must keep of
/// these records needs more than the part of the packets that arrive, 4 MiB here.
/// Another client gets a long message through, as those that keep the room for
/// nothing lose their connection.
#[test]
fn tls_records_never_ended_leave_the_room_to_the_others() {
    // The part has room for 186 of them: 24 KiB for each, 2 of them its own.
    const SILENT: usize = 195;
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let mut ids: Vec<_> = (0..SILENT).map(|n| format!("silent-{n}")).collect();
    ids.push("other".to_owned());
    let pki = tls::pki(&dir, &ids);
    let broker = tls::broker_with(
        &pki,
        "mqttiumd_transit_messages_limit 12M\n",
        &["--max-connections", "200"],
    );
    let mut clients: Vec<_> = (ids.iter())
        .map(|id| {
            let mut client = tls::TlsClient::open(broker.addr, &pki).unwrap();
            assert_eq!(client.connect(id), 0);
            client
        })
        .collect();
    let mut other = clients.pop().unwrap();
    let topic = "atelier/capteur-1/etat";
    let begun = publish(topic, 1, false, 1, None, &[b'x'; 16_000]);
    for silent in &mut clients {
        let record = silent.seal(&begun);
        silent.send_sealed(&record[..record.len() - 1]).unwrap();
    }
    // The longest packet, but for a few bytes.
    let long = publish(topic, 1, false, 1, None, &vec![b'l'; (1 << 20) - 64]);
    let start = Instant::now();
    gets_through(&broker, || {
        other.send(&long);
        assert_eq!(other.read().expect("PUBACK").0, 0x40);
    });
    elapsed(start, "the messages of the other client");
    let closed = closed_for_room(&broker);
    assert!((1..=SILENT).contains(&closed), "{closed} closed");
    drop((clients, other, broker));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A TLS record that a client begins has the time of a packet, here with a
/// Keep Alive of 0. Each of its bytes starts that time again, as without TLS,
/// so a message of several records passes on a slow link; a record whose bytes
/// stop ends the connection.
#[test]
fn a_tls_record_begun_has_the_time_of_a_packet() {
    const PAUSE: Duration = Duration::from_millis(500);
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-limits-pki-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let pki = tls::pki(&dir, &["capteur-1".to_owned()]);
    let broker = tls::broker(&pki, "mqttiumd_partial_packet_timeout 2\n");
    let mut client = tls::TlsClient::open(broker.addr, &pki).unwrap();
    assert_eq!(client.connect("capteur-1"), 0);
    // Two records: the second one takes twice the time of a silent packet.
    let message = publish("atelier/capteur-1/etat", 1, false, 1, None, &[b'x'; 20_000]);
    let records = client.seal(&message);
    let (first, second) = records.split_at(16 * 1024 + 22);
    client.send_sealed(first).unwrap();
    for piece in second.chunks(second.len().div_ceil(8)) {
        std::thread::sleep(PAUSE);
        client.send_sealed(piece).expect("closed while it sends");
    }
    assert_eq!(client.read().expect("PUBACK").0, 0x40);
    let record = client.seal(&PINGREQ);
    let begun = Instant::now();
    client.send_sealed(&record[..record.len() - 1]).unwrap();
    assert!(
        client.ends_within(Duration::from_secs(8)),
        "a record that a client never finishes keeps its connection"
    );
    assert!(begun.elapsed() > Duration::from_millis(1_900));
    let closed = broker.wait_event("the closing", Duration::from_secs(5), |event| {
        kind(event) == "connection_closed"
    });
    assert_eq!(detail(&closed, "code"), "partial_packet_timeout");
    drop((client, broker));
    let _ = std::fs::remove_dir_all(&dir);
}
