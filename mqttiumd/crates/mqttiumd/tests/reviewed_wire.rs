//! Rows of the register reviewed against the gate (slice 5 of lot 13), read
//! on the wire at level 5 and at level 4: what a QoS 0 PUBLISH carries,
//! the PUBLISH properties forwarded unaltered, empty Topic Names and
//! Filters, the codes of a SUBACK, the reason of a PUBACK.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. Every packet read is the answer to a request
//! that the broker answers at once.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start() -> Self {
        Self::start_with(&[])
    }

    /// A broker with `extra` arguments after the usual ones.
    fn start_with(extra: &[&str]) -> Self {
        Self::configured("", extra)
    }

    /// A broker that takes `TOPICS` retained topics.
    fn with_few_retained_topics() -> Self {
        Self::configured(&format!("mqttiumd_max_retained_messages {TOPICS}\n"), &[])
    }

    /// A broker whose configuration file holds `lines`, if there are any.
    fn configured(lines: &str, extra: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-retained-wire-{}-{}",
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
        if !lines.is_empty() {
            let conf = dir.join("mosquitto.conf");
            std::fs::write(&conf, format!("allow_anonymous true\n{lines}")).expect("written");
            command.arg("-c").arg(conf);
        }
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

/// A SUBSCRIBE of `filters`, each with its options byte.
fn filters_request(level: u8, packet_id: u16, filters: &[(&[u8], u8)]) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for (filter, options) in filters {
        bytes_field(filter, &mut body);
        body.push(*options);
    }
    packet(0x82, &body)
}

fn subscribe_request(level: u8, packet_id: u16, filter: &[u8], options: u8) -> Vec<u8> {
    filters_request(level, packet_id, &[(filter, options)])
}

/// An UNSUBSCRIBE of `filters`.
fn unsubscribe_request(level: u8, packet_id: u16, filters: &[&[u8]]) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for filter in filters {
        bytes_field(filter, &mut body);
    }
    packet(0xa2, &body)
}

/// A QoS 1 PUBLISH of `topic` (raw bytes) with identifier `packet_id` and
/// no property.
fn publish_qos1(level: u8, topic: &[u8], packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(payload);
    packet(0x32, &body)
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

/// Reads one PUBLISH (completing its QoS 1 or 2 exchange) with an independent
/// decoder of its variable header and properties.
fn forwarded(client: &mut Client, level: u8) -> Forwarded {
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
    let read = Forwarded {
        first,
        topic,
        packet_id,
        properties,
        payload: body[at..].to_vec(),
    };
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

/// A QoS 0 publication as a QoS 0 subscriber reads it: (first byte, body).
fn qos0_forwarded(level: u8) -> (u8, Vec<u8>) {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"zero-subscriber");
    subscribe(&mut subscriber, level, 1, b"q/0", 0, 0);
    let mut publisher = connected(&broker, level, b"zero-publisher");
    let mut body = Vec::new();
    bytes_field(b"q/0", &mut body);
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(b"zero");
    publisher.send(&packet(0x30, &body));
    // The publisher's PINGREQ, answered after its PUBLISH was taken.
    publisher.send(&[0xc0, 0]);
    assert_eq!(
        publisher.read(),
        Read1::Packet(0xd0, vec![]),
        "conformance-guard: pingresp"
    );
    match subscriber.read() {
        Read1::Packet(first, body) if first >> 4 == 3 => (first, body),
        other => panic!("conformance-guard: forwarded-publish ({other:02x?})"),
    }
}

/// The exact body of the QoS 0 forward: topic, (properties), payload.
fn qos0_body(level: u8) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"q/0", &mut body);
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(b"zero");
    body
}

#[test]
fn a_qos0_forward_has_qos_0_dup_0_and_no_identifier() {
    let (first, body) = qos0_forwarded(V5);
    assert!(
        first & 0x06 == 0,
        "conformance-assert: qos0-qos-0 ({first:02x})"
    );
    assert!(
        first & 0x08 == 0,
        "conformance-assert: qos0-dup-0 ({first:02x})"
    );
    assert_eq!(
        body,
        qos0_body(V5),
        "conformance-assert: qos0-no-identifier"
    );
}

#[test]
fn a_legacy_qos0_forward_has_qos_0_dup_0_and_no_identifier() {
    let (first, body) = qos0_forwarded(V311);
    assert!(
        first & 0x06 == 0,
        "conformance-assert: legacy-qos0-qos-0 ({first:02x})"
    );
    assert!(
        first & 0x08 == 0,
        "conformance-assert: legacy-qos0-dup-0 ({first:02x})"
    );
    assert_eq!(
        body,
        qos0_body(V311),
        "conformance-assert: legacy-qos0-no-identifier"
    );
}

/// A connection with Clean Start `clean` and Session Expiry 300 s, and
/// its CONNACK.
fn session_connected(broker: &Broker, client_id: &[u8], clean: bool) -> (Client, Read1) {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[V5, if clean { 0x02 } else { 0x00 }]);
    body.extend_from_slice(&60u16.to_be_bytes());
    body.extend_from_slice(&[5, 0x11, 0, 0, 1, 0x2c]);
    bytes_field(client_id, &mut body);
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &body));
    let connack = client.read();
    (client, connack)
}

/// One retained QoS 1 publication of `body` (a PUBLISH body with packet
/// identifier 5) as each subscriber reads it, on every path a delivery
/// takes: a live subscriber, a later subscriber's retained replay, and a
/// stored session's offline queue read on its resumption.
fn delivered_on_every_path(body: &[u8]) -> Vec<(&'static str, Forwarded)> {
    let broker = Broker::start();
    let mut live = connected(&broker, V5, b"props-subscriber");
    subscribe(&mut live, V5, 1, b"p/t", 1, 1);
    let (mut offline, connack) = session_connected(&broker, b"props-offline", true);
    assert!(
        matches!(&connack, Read1::Packet(0x20, ack) if ack.len() >= 2 && ack[1] == 0),
        "conformance-guard: offline-connected ({connack:02x?})"
    );
    subscribe(&mut offline, V5, 1, b"p/t", 1, 1);
    offline.send(&[0xe0, 0]);
    assert_eq!(
        offline.read(),
        Read1::Closed,
        "conformance-guard: offline-disconnected"
    );
    let mut publisher = connected(&broker, V5, b"props-publisher");
    publisher.send(&packet(0x33, body));
    assert!(
        matches!(publisher.read(), Read1::Packet(0x40, ack) if ack[..2] == [0, 5]),
        "conformance-guard: publisher-puback"
    );
    let mut paths = vec![("live", forwarded(&mut live, V5))];
    let mut late = connected(&broker, V5, b"props-late");
    subscribe(&mut late, V5, 1, b"p/t", 1, 1);
    paths.push(("retained", forwarded(&mut late, V5)));
    let (mut resumed, connack) = session_connected(&broker, b"props-offline", false);
    assert!(
        matches!(&connack, Read1::Packet(0x20, ack) if ack.len() >= 2 && ack[..2] == [1, 0]),
        "conformance-guard: offline-resumed ({connack:02x?})"
    );
    paths.push(("queued", forwarded(&mut resumed, V5)));
    paths
}

/// Correlation Data is binary: a NUL and a byte no UTF-8 text holds, which
/// a reader of text would cut or replace.
const CORRELATION_DATA: [u8; 4] = [0x41, 0x00, 0xff, 0x42];

#[test]
fn publish_properties_are_forwarded_unaltered_and_in_order() {
    let mut properties = vec![0x08];
    bytes_field(b"resp/topic", &mut properties);
    properties.push(0x09);
    bytes_field(&CORRELATION_DATA, &mut properties);
    for (k, v) in [
        (&b"first"[..], &b"one"[..]),
        (b"second", b"two"),
        (b"first", b"three"),
    ] {
        properties.push(0x26);
        bytes_field(k, &mut properties);
        bytes_field(v, &mut properties);
    }
    let mut body = Vec::new();
    bytes_field(b"p/t", &mut body);
    body.extend_from_slice(&5u16.to_be_bytes());
    varint(properties.len(), &mut body);
    body.extend_from_slice(&properties);
    body.extend_from_slice(b"request");
    // Every subscriber receiving the message: live, retained replay and
    // offline queue.
    for (path, read) in delivered_on_every_path(&body) {
        assert_eq!(
            read.payload, b"request",
            "conformance-guard: delivered ({path})"
        );
        let of = |id: u8| -> Vec<Vec<u8>> {
            read.properties
                .iter()
                .filter(|(i, _)| *i == id)
                .map(|(_, v)| v.clone())
                .collect()
        };
        let mut rt = Vec::new();
        bytes_field(b"resp/topic", &mut rt);
        assert_eq!(
            of(0x08),
            [rt],
            "conformance-assert: response-topic-unaltered ({path})"
        );
        let mut cd = Vec::new();
        bytes_field(&CORRELATION_DATA, &mut cd);
        assert_eq!(
            of(0x09),
            [cd],
            "conformance-assert: correlation-data-unaltered ({path})"
        );
        let pair = |k: &[u8], v: &[u8]| {
            let mut out = Vec::new();
            bytes_field(k, &mut out);
            bytes_field(v, &mut out);
            out
        };
        let sent = [
            pair(b"first", b"one"),
            pair(b"second", b"two"),
            pair(b"first", b"three"),
        ];
        let mut got = of(0x26);
        let mut sorted_sent = sent.to_vec();
        sorted_sent.sort();
        got.sort();
        assert_eq!(
            got, sorted_sent,
            "conformance-assert: user-properties-unaltered ({path}: {read:02x?})"
        );
        assert_eq!(
            of(0x26),
            sent,
            "conformance-assert: user-properties-in-order ({path}: {read:02x?})"
        );
    }
    // Also verify a present zero-length Correlation Data (0x09 0x00 0x00) is
    // forwarded unaltered on all three delivery paths.
    let mut empty_cd_body = Vec::new();
    bytes_field(b"p/t", &mut empty_cd_body);
    empty_cd_body.extend_from_slice(&5u16.to_be_bytes());
    empty_cd_body.extend_from_slice(&[3, 0x09, 0x00, 0x00]);
    empty_cd_body.extend_from_slice(b"empty-cd");
    for (path, read) in delivered_on_every_path(&empty_cd_body) {
        assert_eq!(
            read.payload, b"empty-cd",
            "conformance-guard: delivered-empty-cd ({path})"
        );
        let got_cd: Vec<Vec<u8>> = read
            .properties
            .iter()
            .filter(|(i, _)| *i == 0x09)
            .map(|(_, v)| v.clone())
            .collect();
        assert_eq!(
            got_cd,
            [vec![0x00, 0x00]],
            "conformance-assert: correlation-data-unaltered (zero-length on {path}: {read:02x?})"
        );
    }
}

/// Exercises the minimum valid 1-character Topic Filter / Topic Name (`"a"`)
/// across SUBSCRIBE, an alias-free QoS 1 PUBLISH + delivery, and UNSUBSCRIBE.
fn one_char_topic_works(level: u8) -> bool {
    let broker = Broker::start();
    let mut sub = connected(&broker, level, b"min-len-sub");
    sub.send(&subscribe_request(level, 1, b"a", 1));
    let suback_ok = match sub.read() {
        Read1::Packet(0x90, body) if level == V5 => body == [0, 1, 0, 1],
        Read1::Packet(0x90, body) => body == [0, 1, 1],
        _ => false,
    };
    if !suback_ok {
        return false;
    }
    let mut pub_client = connected(&broker, level, b"min-len-pub");
    pub_client.send(&publish_qos1(level, b"a", 2, b"ok"));
    let puback_ok = matches!(pub_client.read(), Read1::Packet(0x40, body) if body.len() >= 2 && body[..2] == [0, 2]);
    if !puback_ok {
        return false;
    }
    let delivered = forwarded(&mut sub, level);
    if delivered.topic != b"a" || delivered.payload != b"ok" {
        return false;
    }
    sub.send(&unsubscribe_request(level, 3, &[b"a"]));
    match sub.read() {
        Read1::Packet(0xb0, body) if level == V5 => body == [0, 3, 0, 0],
        Read1::Packet(0xb0, body) => body == [0, 3],
        _ => false,
    }
}

/// An empty Topic Filter in a SUBSCRIBE and in an UNSUBSCRIBE, and an
/// empty Topic Name in a QoS 1 PUBLISH without properties (so without a
/// Topic Alias, which the broker's CONNACK does not allow anyway), each
/// sent on a connection of its own: the first packet read after each.
fn empty_names_answered(level: u8) -> Vec<(&'static str, Read1)> {
    let broker = Broker::start();
    [
        ("SUBSCRIBE", subscribe_request(level, 3, b"", 1)),
        ("UNSUBSCRIBE", unsubscribe_request(level, 3, &[b""])),
        ("PUBLISH", publish_qos1(level, b"", 3, b"x")),
    ]
    .into_iter()
    .map(|(case, bytes)| {
        let mut client = connected(&broker, level, b"empty-filter");
        client.send(&bytes);
        (case, client.read())
    })
    .collect()
}

#[test]
fn an_empty_topic_filter_is_refused() {
    let accepted: Vec<_> = empty_names_answered(V5)
        .into_iter()
        .filter(|(_, read)| {
            !(*read == Read1::Closed
                || matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x82)))
        })
        .collect();
    let one_char_ok = one_char_topic_works(V5);
    assert!(
        accepted.is_empty() && one_char_ok,
        "conformance-assert: empty-filter-refused (not refused: {accepted:02x?}; 1-char minimum ok={one_char_ok})"
    );
}

#[test]
fn a_legacy_empty_topic_filter_is_closed() {
    let open: Vec<_> = empty_names_answered(V311)
        .into_iter()
        .filter(|(_, read)| *read != Read1::Closed)
        .collect();
    let one_char_ok = one_char_topic_works(V311);
    assert!(
        open.is_empty() && one_char_ok,
        "conformance-assert: legacy-empty-filter-closed (not closed: {open:02x?}; 1-char minimum ok={one_char_ok})"
    );
}

/// A SUBSCRIBE of three filters at QoS 0, 1 and 2.
fn three_filters(level: u8) -> Vec<u8> {
    filters_request(level, 9, &[(b"c/0", 0), (b"c/1", 1), (b"c/2", 2)])
}

/// SUBSCRIBE requests (identifier 9) whose codes, in the order of their
/// filters, are not in ascending order of value, with those codes: the
/// grants of `three_filters` permuted, and a refused filter (longer than
/// the profile stores) between granted ones.
fn unsorted_requests(level: u8) -> [(Vec<u8>, Vec<u8>); 2] {
    let long = vec![b'l'; 1_100];
    let refused = if level == V5 { 0x97 } else { 0x80 };
    [
        (
            filters_request(level, 9, &[(b"c/2", 2), (b"c/0", 0), (b"c/1", 1)]),
            vec![2, 0, 1],
        ),
        (
            filters_request(
                level,
                9,
                &[(b"c/1", 1), (&long[..], 0), (b"c/2", 2), (b"c/0", 0)],
            ),
            vec![1, refused, 2, 0],
        ),
    ]
}

/// Each (request, codes) of `cases` on a connection of its own: the codes
/// and what was read, for each request not answered by a SUBACK of exactly
/// those codes.
fn suback_order_mismatches(
    level: u8,
    client_id: &[u8],
    cases: &[(Vec<u8>, Vec<u8>)],
) -> Vec<(Vec<u8>, Read1)> {
    let broker = Broker::start();
    cases
        .iter()
        .filter_map(|(request, codes)| {
            let mut client = connected(&broker, level, client_id);
            client.send(request);
            let mut expected = 9u16.to_be_bytes().to_vec();
            if level == V5 {
                expected.push(0);
            }
            expected.extend_from_slice(codes);
            let read = client.read();
            (read != Read1::Packet(0x90, expected)).then(|| (codes.clone(), read))
        })
        .collect()
}

#[test]
fn a_suback_has_one_code_per_filter() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"three-filters");
    client.send(&three_filters(V5));
    assert_eq!(
        client.read(),
        Read1::Packet(0x90, vec![0, 9, 0, 0, 1, 2]),
        "conformance-assert: one-code-per-filter"
    );
}

#[test]
fn a_legacy_suback_follows_the_order_of_the_filters() {
    let mut cases = vec![(three_filters(V311), vec![0, 1, 2])];
    cases.extend(unsorted_requests(V311));
    let wrong = suback_order_mismatches(V311, b"three-filters", &cases);
    assert!(
        wrong.is_empty(),
        "conformance-assert: legacy-suback-order (codes expected, then read: {wrong:02x?})"
    );
}

#[test]
fn a_puback_carries_a_puback_reason() {
    let broker = Broker::with_few_retained_topics();
    let mut client = connected(&broker, V5, b"no-subscriber");
    let mut body = Vec::new();
    bytes_field(b"nobody/listens", &mut body);
    body.extend_from_slice(&4u16.to_be_bytes());
    body.push(0);
    body.extend_from_slice(b"x");
    client.send(&packet(0x32, &body));
    let read = client.read();
    let Read1::Packet(0x40, ack) = &read else {
        panic!("conformance-guard: puback ({read:02x?})");
    };
    let puback_reason = |ack: &[u8]| {
        matches!(
            ack.get(2).copied().unwrap_or(0),
            0x00 | 0x10 | 0x80 | 0x83 | 0x87 | 0x90 | 0x91 | 0x97 | 0x99
        )
    };
    assert!(
        ack[..2] == [0, 4] && puback_reason(ack),
        "conformance-assert: puback-reason-code (no subscriber: {read:02x?})"
    );
    // A refusing PUBACK too: a new retained topic beyond the full retained
    // inventory is refused (facility (d)).
    let refusal = refused_by_full_retained_inventory(&mut client, 1);
    let Read1::Packet(0x40, refused) = &refusal else {
        panic!("conformance-guard: refusing-puback ({refusal:02x?})");
    };
    assert!(
        refused.get(2).is_some_and(|&reason| reason >= 0x80),
        "conformance-guard: refusing-puback-reason ({refusal:02x?})"
    );
    assert!(
        ack[..2] == [0, 4]
            && puback_reason(ack)
            && refused[..2] == OVERFLOW_ID.to_be_bytes()
            && puback_reason(refused),
        "conformance-assert: puback-reason-code (no subscriber: {read:02x?}; refused: {refusal:02x?})"
    );
}

/// The identifier of the publication `refused_by_full_retained_inventory`
/// has refused.
const OVERFLOW_ID: u16 = 0xfff0;

/// The retained topics of `Broker::with_few_retained_topics`.
const TOPICS: u16 = 64;

/// Facility (d), a failure acknowledgement a client can provoke: fills the
/// retained inventory of a broker that has `TOPICS` of them with QoS 1
/// retained publications of `client` (MQTT 5, each acknowledged), then sends
/// one more retained publication of a new topic at `qos` (1 or 2, identifier
/// `OVERFLOW_ID`): returns the broker's answer to it, a refusing PUBACK or
/// PUBREC (Quota exceeded).
fn refused_by_full_retained_inventory(client: &mut Client, qos: u8) -> Read1 {
    // Within the broker's Receive Maximum.
    const BATCH: u16 = 8;
    let retained = |id: u16, qos: u8, topic: &[u8]| {
        let mut body = Vec::new();
        bytes_field(topic, &mut body);
        body.extend_from_slice(&id.to_be_bytes());
        body.push(0);
        body.extend_from_slice(b"r");
        packet(0x31 | (qos << 1), &body)
    };
    for batch in (1..=TOPICS).step_by(usize::from(BATCH)) {
        let mut bytes = Vec::new();
        for id in batch..batch + BATCH {
            bytes.extend_from_slice(&retained(id, 1, format!("inventory/{id}").as_bytes()));
        }
        client.send(&bytes);
        for id in batch..batch + BATCH {
            let read = client.read();
            assert!(
                matches!(&read, Read1::Packet(0x40, ack) if ack[..2] == id.to_be_bytes()
                    && ack.get(2).is_none_or(|&reason| reason < 0x80)),
                "conformance-guard: retained-inventory-filled ({id}: {read:02x?})"
            );
        }
    }
    client.send(&retained(OVERFLOW_ID, qos, b"inventory/overflow"));
    client.read()
}

/// A QoS 1 and a QoS 2 exchange of a publisher, then the QoS 2 delivery
/// of a subscriber: (PUBACK, PUBREC, PUBCOMP) read by the publisher and the
/// PUBREL read by the subscriber, with the identifiers sent.
fn exchanges(level: u8) -> ([Read1; 3], Read1, [u8; 2]) {
    exchanges_with(level, None)
}

/// `exchanges`, the subscriber's PUBREC carrying `pubrec_reason` (MQTT 5)
/// when given, short when not.
fn exchanges_with(level: u8, pubrec_reason: Option<u8>) -> ([Read1; 3], Read1, [u8; 2]) {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"ack-subscriber");
    subscribe(&mut subscriber, level, 1, b"a/2", 2, 2);
    let mut publisher = connected(&broker, level, b"ack-publisher");
    let publish = |qos: u8, id: u16| {
        let mut body = Vec::new();
        bytes_field(b"a/2", &mut body);
        body.extend_from_slice(&id.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"ack");
        packet(0x30 | (qos << 1), &body)
    };
    publisher.send(&publish(1, 0x0a0b));
    let puback = publisher.read();
    publisher.send(&publish(2, 0x0c0d));
    let pubrec = publisher.read();
    publisher.send(&[0x62, 2, 0x0c, 0x0d]);
    let pubcomp = publisher.read();
    // The subscriber's first delivery (QoS 1, from the QoS 1 publication)
    // is acknowledged; the second is QoS 2.
    let mut pubrel = Read1::Closed;
    let mut sent = [0, 0];
    for _ in 0..2 {
        let Read1::Packet(first, body) = subscriber.read() else {
            panic!("conformance-guard: delivery");
        };
        assert!(first >> 4 == 3, "conformance-guard: delivery ({first:02x})");
        let id = [body[5], body[6]];
        match (first >> 1) & 3 {
            1 => subscriber.send(&[0x40, 2, id[0], id[1]]),
            2 => {
                let mut pubrec = id.to_vec();
                pubrec.extend(pubrec_reason);
                subscriber.send(&packet(0x50, &pubrec));
                pubrel = subscriber.read();
                sent = id;
                subscriber.send(&[0x70, 2, id[0], id[1]]);
            }
            _ => panic!("conformance-guard: qos ({first:02x})"),
        }
    }
    ([puback, pubrec, pubcomp], pubrel, sent)
}

fn ack_of(read: &Read1, kind: u8) -> Option<[u8; 2]> {
    match read {
        Read1::Packet(first, body) if *first == kind && body.len() >= 2 => Some([body[0], body[1]]),
        _ => None,
    }
}

/// Sends a QoS 0 PUBLISH followed by PINGREQ, confirms the subscriber receives
/// the QoS 0 delivery so the broker finishes the exchange, then sends a second
/// PINGREQ and returns both packets read by the publisher (neither may be a
/// spurious PUBACK/PUBREC before or after the first PINGRESP).
fn after_qos0_publish(level: u8) -> [Read1; 2] {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, level, b"qos0-subscriber");
    subscribe(&mut subscriber, level, 1, b"a/0", 0, 0);
    let mut publisher = connected(&broker, level, b"qos0-publisher");
    let mut body = Vec::new();
    bytes_field(b"a/0", &mut body);
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(b"zero");
    let mut bytes = packet(0x30, &body);
    bytes.extend_from_slice(&[0xc0, 0]);
    publisher.send(&bytes);
    let first = publisher.read();
    let delivered = forwarded(&mut subscriber, level);
    assert!(
        delivered.topic == b"a/0" && delivered.payload == b"zero",
        "conformance-guard: qos0-delivered ({delivered:02x?})"
    );
    publisher.send(&[0xc0, 0]);
    let second = publisher.read();
    [first, second]
}

/// Holds two outgoing QoS 2 deliveries simultaneously so the broker assigns two
/// distinct Packet Identifiers, answers each with PUBREC (`pubrec_reason`), and
/// returns each `(sent_id, pubrel_read)` pair.
fn two_qos2_pubrels(pubrec_reason: Option<u8>) -> [([u8; 2], Read1); 2] {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"two-q2-sub");
    subscribe(&mut subscriber, V5, 1, b"q2/t", 2, 2);
    let mut publisher = connected(&broker, V5, b"two-q2-pub");
    for id in [0x0c0du16, 0x0e0f] {
        let mut body = Vec::new();
        bytes_field(b"q2/t", &mut body);
        body.extend_from_slice(&id.to_be_bytes());
        body.push(0);
        body.extend_from_slice(b"ack");
        publisher.send(&packet(0x34, &body));
        assert!(
            matches!(publisher.read(), Read1::Packet(0x50, b) if b[..2] == id.to_be_bytes()),
            "conformance-guard: two-q2-pubrec ({id:#06x})"
        );
        publisher.send(&packet(0x62, &id.to_be_bytes()));
        assert!(
            matches!(publisher.read(), Read1::Packet(0x70, b) if b[..2] == id.to_be_bytes()),
            "conformance-guard: two-q2-pubcomp ({id:#06x})"
        );
    }
    let mut ids = [[0u8; 2]; 2];
    for slot in &mut ids {
        let Read1::Packet(first, body) = subscriber.read() else {
            panic!("conformance-guard: two-q2-delivery");
        };
        assert!(
            first >> 4 == 3 && (first >> 1) & 3 == 2,
            "conformance-guard: two-q2-delivery ({first:#04x})"
        );
        let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        *slot = [body[2 + len], body[3 + len]];
    }
    assert_ne!(
        ids[0], ids[1],
        "conformance-guard: two-q2-distinct-ids ({ids:02x?})"
    );
    ids.map(|id| {
        let mut pubrec = id.to_vec();
        pubrec.extend(pubrec_reason);
        subscriber.send(&packet(0x50, &pubrec));
        let pubrel = subscriber.read();
        subscriber.send(&[0x70, 2, id[0], id[1]]);
        (id, pubrel)
    })
}

#[test]
fn acknowledgements_carry_the_identifier_they_answer() {
    let ([puback, pubrec, pubcomp], _pubrel, _sent) = exchanges(V5);
    let after_qos0 = after_qos0_publish(V5);
    assert!(
        matches!(pubrec, Read1::Packet(0x50, _))
            && after_qos0 == [Read1::Packet(0xd0, vec![]), Read1::Packet(0xd0, vec![])],
        "conformance-assert: qos2-answered-by-pubrec ({pubrec:02x?}; after a QoS 0 PUBLISH: {after_qos0:02x?})"
    );
    assert_eq!(
        ack_of(&puback, 0x40),
        Some([0x0a, 0x0b]),
        "conformance-assert: puback-identifier ({puback:02x?})"
    );
    assert_eq!(
        ack_of(&pubrec, 0x50),
        Some([0x0c, 0x0d]),
        "conformance-assert: pubrec-identifier ({pubrec:02x?})"
    );
    assert_eq!(
        ack_of(&pubcomp, 0x70),
        Some([0x0c, 0x0d]),
        "conformance-assert: pubcomp-identifier ({pubcomp:02x?})"
    );
    // Match two distinct outgoing QoS 2 identifiers to their own PUBRELs for
    // both short PUBREC (0x00) and PUBREC 0x10 (No matching subscribers).
    let pairs_0x00 = two_qos2_pubrels(None);
    let pairs_0x10 = two_qos2_pubrels(Some(0x10));
    assert!(
        pairs_0x00
            .iter()
            .chain(pairs_0x10.iter())
            .all(|(id, pubrel)| ack_of(pubrel, 0x62) == Some(*id)),
        "conformance-assert: pubrel-identifier (0x00: {pairs_0x00:02x?}; 0x10: {pairs_0x10:02x?})"
    );
}

#[test]
fn a_legacy_pubrec_carries_the_identifier_of_its_publish() {
    let ([_, pubrec, _], _, _) = exchanges(V311);
    assert_eq!(
        ack_of(&pubrec, 0x50),
        Some([0x0c, 0x0d]),
        "conformance-assert: legacy-pubrec-identifier ({pubrec:02x?})"
    );
    // The rest of the 3.1.1 receiver's sequence, on one identifier: a copy
    // before the PUBREL gets a PUBREC and is not delivered twice; the
    // PUBREL gets a PUBCOMP with its identifier; after the PUBCOMP the
    // identifier starts a new publication.
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"seq-subscriber");
    subscribe(&mut subscriber, V311, 1, b"a/2", 2, 2);
    let mut publisher = connected(&broker, V311, b"seq-publisher");
    let publish = |dup: bool, payload: &[u8]| {
        let mut body = Vec::new();
        bytes_field(b"a/2", &mut body);
        body.extend_from_slice(&[0x0c, 0x0d]);
        body.extend_from_slice(payload);
        packet(if dup { 0x3c } else { 0x34 }, &body)
    };
    let mut answers = Vec::new();
    publisher.send(&publish(false, b"first"));
    answers.push(publisher.read());
    publisher.send(&publish(true, b"first"));
    answers.push(publisher.read());
    publisher.send(&[0x62, 2, 0x0c, 0x0d]);
    answers.push(publisher.read());
    publisher.send(&publish(false, b"second"));
    answers.push(publisher.read());
    publisher.send(&[0x62, 2, 0x0c, 0x0d]);
    answers.push(publisher.read());
    let expected = [0x50, 0x50, 0x70, 0x50, 0x70];
    assert!(
        answers
            .iter()
            .zip(expected)
            .all(|(read, kind)| ack_of(read, kind) == Some([0x0c, 0x0d])),
        "the 3.1.1 receiver's sequence on one identifier: {answers:02x?}"
    );
    // The subscriber answers each QoS 2 PUBLISH with PUBREC and each PUBREL
    // with PUBCOMP, in whatever order they come, up to the second message.
    let mut payloads: Vec<Vec<u8>> = Vec::new();
    while !payloads.iter().any(|p| p == b"second") {
        match subscriber.read() {
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let at = 2 + length;
                subscriber.send(&packet(0x50, &body[at..at + 2]));
                payloads.push(body[at + 2..].to_vec());
            }
            Read1::Packet(0x62, body) => subscriber.send(&packet(0x70, &body[..2])),
            other => panic!("a delivery ({other:02x?})"),
        }
        assert!(payloads.len() <= 4, "deliveries {payloads:02x?}");
    }
    assert_eq!(
        payloads,
        [b"first".to_vec(), b"second".to_vec()],
        "one onward copy of the first publication, and the second as a new one"
    );
}

/// MQTT 3.1.1 MQTT-2.3.1-6 for the acknowledgements the server writes to a
/// publisher: the PUBACK and the PUBREC carry the identifier of the
/// PUBLISH they answer (the PUBREL half is witnessed in
/// `resume_phases_wire.rs`).
#[test]
fn a_legacy_publisher_acknowledgement_keeps_the_identifier_of_its_publish() {
    let ([puback, pubrec, _], _, _) = exchanges(V311);
    assert_eq!(
        ack_of(&puback, 0x40),
        Some([0x0a, 0x0b]),
        "conformance-assert: legacy-puback-same-identifier ({puback:02x?})"
    );
    assert_eq!(
        ack_of(&pubrec, 0x50),
        Some([0x0c, 0x0d]),
        "conformance-assert: legacy-pubrec-same-identifier ({pubrec:02x?})"
    );
}

#[test]
fn every_acknowledgement_keeps_the_identifier_of_its_publish() {
    let ([puback, pubrec, pubcomp], pubrel, sent) = exchanges(V5);
    assert!(
        ack_of(&puback, 0x40) == Some([0x0a, 0x0b])
            && ack_of(&pubrec, 0x50) == Some([0x0c, 0x0d])
            && ack_of(&pubcomp, 0x70) == Some([0x0c, 0x0d])
            && ack_of(&pubrel, 0x62) == Some(sent),
        "conformance-assert: acks-same-identifier ({puback:02x?} {pubrec:02x?} {pubcomp:02x?} {pubrel:02x?} for {sent:02x?})"
    );
}

/// The SUBACK of `three_filters` and the packet read after it: the SUBACK
/// of a SUBSCRIBE of `c/m` (identifier 10) sent with it. (A PINGREQ is no
/// fence: its PINGRESP may overtake a SUBACK that waits for its commit.)
fn three_filters_answered(level: u8, client_id: &[u8]) -> (Read1, Read1) {
    let broker = Broker::start();
    let mut client = connected(&broker, level, client_id);
    let mut bytes = three_filters(level);
    bytes.extend_from_slice(&subscribe_request(level, 10, b"c/m", 0));
    client.send(&bytes);
    (client.read(), client.read())
}

/// The SUBACK of the SUBSCRIBE of `c/m` sent behind `three_filters`.
fn fence_suback(level: u8) -> Read1 {
    Read1::Packet(
        0x90,
        if level == V5 {
            vec![0, 10, 0, 0]
        } else {
            vec![0, 10, 0]
        },
    )
}

#[test]
fn a_suback_uses_subscribe_reason_codes_in_the_order_of_the_filters() {
    let (suback, _) = three_filters_answered(V5, b"ordered-filters");
    let Read1::Packet(0x90, body) = &suback else {
        panic!("conformance-guard: suback ({suback:02x?})");
    };
    let codes = &body[3..];
    assert!(
        codes.len() == 3
            && codes.iter().all(|code| matches!(
                code,
                0 | 1 | 2 | 0x80 | 0x83 | 0x87 | 0x8f | 0x91 | 0x97 | 0x9e | 0xa1 | 0xa2
            )),
        "conformance-assert: suback-reason-in-set ({codes:02x?})"
    );
    let unsorted = suback_order_mismatches(V5, b"ordered-filters", &unsorted_requests(V5));
    assert!(
        codes == [0, 1, 2] && unsorted.is_empty(),
        "conformance-assert: suback-order ({codes:02x?}; codes expected, then read: {unsorted:02x?})"
    );
}

/// `three_filters_answered`, then a QoS 2 publication on each of `c/0`,
/// `c/1` and `c/2` and a QoS 0 one on the fence's `c/m`: the (topic, QoS)
/// of every delivery the subscriber reads up to `c/m`. Each installed
/// filter delivers at its grant (the publication's QoS 2 at most).
fn three_filters_installed(level: u8, client_id: &[u8]) -> (Read1, Read1, Vec<(Vec<u8>, u8)>) {
    let (suback, after, delivered, _) = filters_installed(
        level,
        client_id,
        three_filters(level),
        &[b"c/0", b"c/1", b"c/2"],
    );
    (suback, after, delivered)
}

/// The number of filters of the first SUBSCRIBE in `bytes` (each a
/// two-byte length, the filter, then an options byte).
fn request_filters(bytes: &[u8], level: u8) -> usize {
    let (length, used) = read_varint(&bytes[1..]);
    let body = &bytes[1 + used..1 + used + length];
    // The identifier, then (MQTT 5) an empty property list.
    let mut at = if level == V5 { 3 } else { 2 };
    let mut count = 0;
    while at + 2 <= body.len() {
        at += 2 + usize::from(u16::from_be_bytes([body[at], body[at + 1]])) + 1;
        count += 1;
    }
    count
}

/// What `filters_installed` observed: the SUBACK, the fence's SUBACK,
/// the (topic, QoS) of each delivery, and the filters the store routes.
type Installed = (Read1, Read1, Vec<(Vec<u8>, u8)>, Vec<Vec<u8>>);

/// The SUBSCRIBE `request` (identifier 9) with the fence behind it, then
/// a QoS 2 publication on each of `topics` and a QoS 0 one on `c/m`: the
/// SUBACK, the fence's SUBACK, and the (topic, QoS) of every delivery up to
/// `c/m`.
fn filters_installed(level: u8, client_id: &[u8], request: Vec<u8>, topics: &[&[u8]]) -> Installed {
    let broker = Broker::start();
    let mut client = connected(&broker, level, client_id);
    let mut bytes = request;
    bytes.extend_from_slice(&subscribe_request(level, 10, b"c/m", 0));
    client.send(&bytes);
    let (suback, after) = (client.read(), client.read());
    // A SUBACK without one code per filter of the request (its last byte
    // per filter after the identifier) is judged at once: no delivery
    // phase on a broker that answered the request wrongly.
    let filters = request_filters(&bytes, level);
    let codes = match &suback {
        Read1::Packet(0x90, body) => body.len() - 2 - usize::from(level == V5),
        _ => 0,
    };
    if codes != filters {
        return (suback, after, Vec::new(), Vec::new());
    }
    let mut publisher = connected(&broker, level, b"three-filters-publisher");
    for (index, topic) in topics.iter().copied().enumerate() {
        let id = 20 + index as u16;
        let mut body = Vec::new();
        bytes_field(topic, &mut body);
        body.extend_from_slice(&id.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"x");
        publisher.send(&packet(0x34, &body));
        let pubrec = publisher.read();
        assert!(
            matches!(&pubrec, Read1::Packet(0x50, b) if b[..2] == id.to_be_bytes()),
            "conformance-guard: publisher-pubrec ({pubrec:02x?})"
        );
        publisher.send(&packet(0x62, &id.to_be_bytes()));
        let pubcomp = publisher.read();
        assert!(
            matches!(&pubcomp, Read1::Packet(0x70, b) if b[..2] == id.to_be_bytes()),
            "conformance-guard: publisher-pubcomp ({pubcomp:02x?})"
        );
    }
    let mut marker = Vec::new();
    bytes_field(b"c/m", &mut marker);
    if level == V5 {
        marker.push(0);
    }
    marker.extend_from_slice(b"m");
    publisher.send(&packet(0x30, &marker));
    // Every PUBLISH up to the marker, each acknowledged as it comes (a
    // PUBREL of a QoS 2 delivery may follow a later PUBLISH).
    let mut delivered = Vec::new();
    let mut reads = 0;
    while reads < 12 {
        reads += 1;
        match client.read() {
            Read1::Packet(first, body) if first >> 4 == 3 => {
                let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let topic = body[2..2 + length].to_vec();
                let qos = (first >> 1) & 3;
                let id = &body[2 + length..2 + length + 2.min(usize::from(qos) * 2)];
                match qos {
                    1 => client.send(&packet(0x40, id)),
                    2 => client.send(&packet(0x50, id)),
                    _ => {}
                }
                let last = topic == b"c/m";
                delivered.push((topic, qos));
                if last {
                    break;
                }
            }
            Read1::Packet(0x62, body) => client.send(&packet(0x70, &body[..2])),
            // A further SUBACK (a broker that splits its answer): recorded,
            // so the assertion sees it.
            Read1::Packet(0x90, _) => delivered.push((b"SUBACK".to_vec(), 0)),
            other => panic!("conformance-guard: three-filters-delivery ({other:02x?})"),
        }
    }
    // The filters the store holds a route for, once the fence was read.
    let routes = mqttiumd_store_volatile::LogStore::inspect(&broker.dir.join("store.sqlite"))
        .unwrap_or_else(|e| panic!("conformance-guard: store-inspected ({e:?})"))
        .routes
        .into_keys()
        .collect();
    (suback, after, delivered, routes)
}

/// Each of the three filters delivered at its grant, then the fence.
fn installed_at_grants() -> Vec<(Vec<u8>, u8)> {
    vec![
        (b"c/0".to_vec(), 0),
        (b"c/1".to_vec(), 1),
        (b"c/2".to_vec(), 2),
        (b"c/m".to_vec(), 0),
    ]
}

#[test]
fn a_subscribe_of_several_filters_gets_one_suback() {
    // As `three_filters_installed`, but the deliveries are collected as the
    // four distinct (topic, QoS) of `installed_at_grants` under one
    // deadline, in any order: the QoS 0 delivery on `c/m` may overtake the
    // QoS 2 one on `c/2`. Each is acknowledged as it comes; a further
    // SUBACK, or a delivery that is not one of the four or is repeated,
    // ends the collection and fails the assertion.
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"one-suback");
    let mut bytes = three_filters(V5);
    bytes.extend_from_slice(&subscribe_request(V5, 10, b"c/m", 0));
    client.send(&bytes);
    let (suback, after) = (client.read(), client.read());
    let expected = installed_at_grants();
    let mut delivered: Vec<(Vec<u8>, u8)> = Vec::new();
    let codes = match &suback {
        Read1::Packet(0x90, body) => body.len() - 3,
        _ => 0,
    };
    if codes == request_filters(&bytes, V5) {
        let mut publisher = connected(&broker, V5, b"three-filters-publisher");
        for (index, topic) in [&b"c/0"[..], b"c/1", b"c/2"].into_iter().enumerate() {
            let id = 20 + index as u16;
            let mut body = Vec::new();
            bytes_field(topic, &mut body);
            body.extend_from_slice(&id.to_be_bytes());
            body.push(0);
            body.extend_from_slice(b"x");
            publisher.send(&packet(0x34, &body));
            let pubrec = publisher.read();
            assert!(
                matches!(&pubrec, Read1::Packet(0x50, b) if b[..2] == id.to_be_bytes()),
                "conformance-guard: publisher-pubrec ({pubrec:02x?})"
            );
            publisher.send(&packet(0x62, &id.to_be_bytes()));
            let pubcomp = publisher.read();
            assert!(
                matches!(&pubcomp, Read1::Packet(0x70, b) if b[..2] == id.to_be_bytes()),
                "conformance-guard: publisher-pubcomp ({pubcomp:02x?})"
            );
        }
        let mut marker = Vec::new();
        bytes_field(b"c/m", &mut marker);
        marker.push(0);
        marker.extend_from_slice(b"m");
        publisher.send(&packet(0x30, &marker));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !expected.iter().all(|pair| delivered.contains(pair)) {
            // Waits for the next packet until the deadline; a packet that
            // has begun is then read whole.
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                break;
            }
            client.stream.set_read_timeout(Some(left)).unwrap();
            let pending = client.stream.peek(&mut [0u8; 1]);
            client
                .stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            match pending {
                Ok(n) if n > 0 => {}
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    break;
                }
                _ => panic!("conformance-guard: three-filters-delivery (closed: {pending:?})"),
            }
            match client.read() {
                Read1::Packet(first, body) if first >> 4 == 3 => {
                    let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let topic = body[2..2 + length].to_vec();
                    let qos = (first >> 1) & 3;
                    let id = &body[2 + length..2 + length + 2.min(usize::from(qos) * 2)];
                    match qos {
                        1 => client.send(&packet(0x40, id)),
                        2 => client.send(&packet(0x50, id)),
                        _ => {}
                    }
                    let pair = (topic, qos);
                    let unexpected = !expected.contains(&pair) || delivered.contains(&pair);
                    delivered.push(pair);
                    if unexpected {
                        break;
                    }
                }
                Read1::Packet(0x62, body) => client.send(&packet(0x70, &body[..2])),
                // A further SUBACK (a broker that splits its answer):
                // recorded, so the assertion sees it.
                Read1::Packet(0x90, _) => {
                    delivered.push((b"SUBACK".to_vec(), 0));
                    break;
                }
                other => panic!("conformance-guard: three-filters-delivery ({other:02x?})"),
            }
        }
    }
    let all_four =
        delivered.len() == expected.len() && expected.iter().all(|pair| delivered.contains(pair));
    assert!(
        suback == Read1::Packet(0x90, vec![0, 9, 0, 0, 1, 2])
            && after == fence_suback(V5)
            && all_four,
        "conformance-assert: one-suback-for-all-filters ({suback:02x?} then {after:02x?}; delivered {delivered:02x?})"
    );
}

#[test]
fn a_legacy_subscribe_of_several_filters_gets_one_suback() {
    let (suback, after, delivered) = three_filters_installed(V311, b"one-suback");
    assert!(
        suback == Read1::Packet(0x90, vec![0, 9, 0, 1, 2])
            && after == fence_suback(V311)
            && delivered == installed_at_grants(),
        "conformance-assert: legacy-one-suback-for-all-filters ({suback:02x?} then {after:02x?}; delivered {delivered:02x?})"
    );
}

#[test]
fn a_legacy_suback_has_a_return_code_per_filter() {
    // Four filters, one this profile refuses at level 4 between granted
    // ones: a filter longer than the profile stores (1,100 bytes, 0x80 at
    // level 4: it holds no subscription and can hold none). Each code is
    // compared with what the filter then shows: a QoS 2 publication on
    // `c/0`, `c/1` and `c/2` is delivered at the grant of its filter, and
    // the store holds no route for the refused one.
    let long: Vec<u8> = std::iter::repeat_n(b'l', 1_100).collect();
    let mut body = 9u16.to_be_bytes().to_vec();
    for (filter, qos) in [(&b"c/0"[..], 0u8), (&long[..], 1), (b"c/1", 1), (b"c/2", 2)] {
        bytes_field(filter, &mut body);
        body.push(qos);
    }
    let (suback, _, delivered, routes) = filters_installed(
        V311,
        b"code-per-filter",
        packet(0x82, &body),
        &[b"c/0", b"c/1", b"c/2"],
    );
    let codes = match &suback {
        Read1::Packet(0x90, body) if body.len() == 6 && body[..2] == [0, 9] => body[2..].to_vec(),
        _ => Vec::new(),
    };
    let refused_installed = routes.contains(&long);
    assert!(
        codes == [0, 0x80, 1, 2] && delivered == installed_at_grants() && !refused_installed,
        "conformance-assert: legacy-code-per-filter ({suback:02x?}; delivered {delivered:02x?}; refused filter installed {refused_installed})"
    );
}

/// Subscribes `u/1`, `u/2` and `u/keep`, then sends an UNSUBSCRIBE of
/// `u/1`, `u/2` and the absent `u/none` with an UNSUBSCRIBE of `u/none`
/// (identifier 0x0A0C) as a fence: the two packets read after them, then
/// the first delivery after QoS 0 publications on `u/1`, `u/2` and `u/keep`.
fn three_unsubscribed(level: u8) -> (Read1, Read1, Forwarded) {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"unsubscriber");
    for (id, filter) in [(1, &b"u/1"[..]), (2, b"u/2"), (3, b"u/keep")] {
        subscribe(&mut client, level, id, filter, 0, 0);
    }
    let mut body = 0x0a0bu16.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for filter in [&b"u/1"[..], b"u/2", b"u/none"] {
        bytes_field(filter, &mut body);
    }
    let mut bytes = packet(0xa2, &body);
    let mut fence = 0x0a0cu16.to_be_bytes().to_vec();
    if level == V5 {
        fence.push(0);
    }
    bytes_field(b"u/none", &mut fence);
    bytes.extend_from_slice(&packet(0xa2, &fence));
    client.send(&bytes);
    let (unsuback, after) = (client.read(), client.read());
    let mut publisher = connected(&broker, level, b"unsubscribe-publisher");
    for topic in [&b"u/1"[..], b"u/2", b"u/keep"] {
        let mut body = Vec::new();
        bytes_field(topic, &mut body);
        if level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"x");
        publisher.send(&packet(0x30, &body));
    }
    let first = if matches!(&after, Read1::Packet(0xb0, body) if body[..2] == [0x0a, 0x0c]) {
        forwarded(&mut client, level)
    } else {
        Forwarded {
            first: 0,
            topic: Vec::new(),
            packet_id: None,
            properties: Vec::new(),
            payload: Vec::new(),
        }
    };
    (unsuback, after, first)
}

#[test]
fn an_unsubscribe_of_several_filters_gets_one_unsuback() {
    let (unsuback, after, first) = three_unsubscribed(V5);
    assert!(
        matches!(&unsuback, Read1::Packet(0xb0, body) if body[..2] == [0x0a, 0x0b]),
        "conformance-assert: unsuback-sent ({unsuback:02x?})"
    );
    assert!(
        unsuback == Read1::Packet(0xb0, vec![0x0a, 0x0b, 0, 0, 0, 0x11])
            && after == Read1::Packet(0xb0, vec![0x0a, 0x0c, 0, 0x11])
            && first.topic == b"u/keep",
        "conformance-assert: one-unsuback-for-all-filters ({unsuback:02x?} then {after:02x?}, first delivery {:?})",
        String::from_utf8_lossy(&first.topic)
    );
}

#[test]
fn a_legacy_unsubscribe_of_several_filters_gets_one_unsuback() {
    let (unsuback, after, first) = three_unsubscribed(V311);
    assert!(
        unsuback == Read1::Packet(0xb0, vec![0x0a, 0x0b])
            && after == Read1::Packet(0xb0, vec![0x0a, 0x0c])
            && first.topic == b"u/keep",
        "conformance-assert: legacy-one-unsuback-for-all-filters ({unsuback:02x?} then {after:02x?}, first delivery {:?})",
        String::from_utf8_lossy(&first.topic)
    );
}

#[test]
fn a_legacy_publish_has_its_topic_name_first() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"topic-first-subscriber");
    subscribe(&mut subscriber, V311, 1, b"tn/#", 1, 1);
    let mut publisher = connected(&broker, V311, b"topic-first-publisher");
    // An ASCII Topic Name, and one of characters encoded on two, three and
    // four bytes.
    for (id, topic) in [(5u16, "tn/first"), (6, "tn/\u{e9}\u{20ac}\u{1d11e}")] {
        publisher.send(&publish_qos1(V311, topic.as_bytes(), id, b"payload"));
        let read = subscriber.read();
        let Read1::Packet(first, body) = &read else {
            panic!("conformance-guard: forwarded-publish ({read:02x?})");
        };
        assert!(
            *first >> 4 == 3 && (first >> 1) & 3 == 1,
            "conformance-guard: qos1-forward ({first:02x})"
        );
        let n = topic.len();
        assert!(
            body.len() == 2 + n + 2 + 7
                && body[..2] == (n as u16).to_be_bytes()
                && &body[2..2 + n] == topic.as_bytes()
                && body[2 + n..4 + n] != [0, 0]
                && &body[4 + n..] == b"payload",
            "conformance-assert: legacy-topic-first ({topic:?}: {body:02x?})"
        );
        subscriber.send(&packet(0x40, &body[2 + n..4 + n]));
    }
    let mut ill_formed = connected(&broker, V311, b"topic-first-ill-formed");
    ill_formed.send(&publish_qos1(V311, b"tn/\xff", 7, b"payload"));
    let read = ill_formed.read();
    assert_eq!(
        read,
        Read1::Closed,
        "conformance-assert: legacy-topic-first (an ill-formed UTF-8 Topic Name is not closed)"
    );
    // An identifier-first QoS 1 PUBLISH whose standard Topic-Name-first reading
    // begins with a NUL byte (invalid UTF-8 topic) must close the connection.
    let mut reordered_body = 7u16.to_be_bytes().to_vec();
    bytes_field(b"tn/a", &mut reordered_body);
    reordered_body.extend_from_slice(b"payload");
    let mut reordered = connected(&broker, V311, b"topic-first-reordered");
    reordered.send(&packet(0x32, &reordered_body));
    let read_reordered = reordered.read();
    assert_eq!(
        read_reordered,
        Read1::Closed,
        "conformance-assert: legacy-topic-first (identifier-first QoS 1 PUBLISH was not closed: {read_reordered:02x?})"
    );
}

#[test]
fn reserved_subscription_option_bits_make_the_subscribe_malformed() {
    let broker = Broker::start();
    let mut accepted = Vec::new();
    // Bit 6, bit 7 and both, on the only filter and on a second filter
    // behind a valid one.
    for reserved in [0x40u8, 0x80, 0xc0] {
        let only: &[(&[u8], u8)] = &[(b"r/t", reserved | 1)];
        let second: &[(&[u8], u8)] = &[(b"r/a", 1), (b"r/t", reserved | 1)];
        for filters in [only, second] {
            let mut client = connected(&broker, V5, b"reserved-options");
            client.send(&filters_request(V5, 1, filters));
            let read = client.read();
            if !(read == Read1::Closed
                || matches!(&read, Read1::Packet(0xe0, body) if body.first() == Some(&0x81)))
            {
                accepted.push((filters.len(), reserved, read));
            }
        }
    }
    assert!(
        accepted.is_empty(),
        "conformance-assert: reserved-option-bits-malformed (not refused, as (filters, reserved bits, read): {accepted:02x?})"
    );
}

#[test]
fn a_legacy_publish_split_across_writes_arrives_whole() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V311, b"split-subscriber");
    subscribe(&mut subscriber, V311, 1, b"sp/t", 0, 0);
    let mut publisher = connected(&broker, V311, b"split-publisher");
    let mut body = Vec::new();
    bytes_field(b"sp/t", &mut body);
    body.extend_from_slice(b"an ordered lossless stream");
    let bytes = packet(0x30, &body);
    // The packet in three writes, its body cut twice, 100 ms apart.
    for part in [&bytes[..9], &bytes[9..20], &bytes[20..]] {
        publisher.send(part);
        publisher.stream.flush().unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    // A PINGREQ follows on the stream: a parser that lost a byte completes
    // the PUBLISH with it instead of waiting.
    publisher.send(&[0xc0, 0]);
    let read = subscriber.read();
    assert_eq!(
        read,
        Read1::Packet(0x30, body),
        "conformance-assert: legacy-stream-lossless"
    );
    assert_eq!(
        publisher.read(),
        Read1::Packet(0xd0, vec![]),
        "conformance-guard: pingresp"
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
