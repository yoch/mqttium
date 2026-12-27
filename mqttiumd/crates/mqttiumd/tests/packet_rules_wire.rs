//! Packet rules read on the wire (slice 4 of lot 13), at level 5 and at
//! level 4: the Topic Name of a received PUBLISH, the reserved flags of a
//! received fixed header, and the fixed-header flags of every control
//! packet the broker writes.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. A refusal is never inferred from a silent
//! read: each refused packet is a QoS 1 or 2 exchange (or a SUBSCRIBE)
//! that an accepting broker answers at once, so the first packet read
//! after it decides: an acknowledgement, or a DISCONNECT / a close. Where
//! a clause requires the close after a DISCONNECT, it is then observed
//! passively: nothing more is sent, and end of stream or a reset must come
//! within 3 s.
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
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-packet-rules-wire-{}-{}",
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

    /// Whether the broker closes the connection within `limit`, observed
    /// passively (nothing is sent): end of stream or a reset. A packet, or
    /// silence until `limit`, leaves it open.
    fn closed_within(&mut self, limit: Duration) -> bool {
        // An interrupted read is retried until the same deadline; a
        // timed-out one is never a close.
        let deadline = std::time::Instant::now() + limit;
        let mut byte = [0u8; 1];
        let closed = loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                break false;
            }
            self.stream.set_read_timeout(Some(left)).unwrap();
            match self.stream.read(&mut byte) {
                Ok(0) => break true,
                Ok(_) => break false,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => {
                    break matches!(
                        e.kind(),
                        ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                            | ErrorKind::BrokenPipe
                    );
                }
            }
        };
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        closed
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

/// A SUBSCRIBE of `filters` at QoS 1, answered by a SUBACK granting each.
fn subscribe(client: &mut Client, level: u8, packet_id: u16, filters: &[&[u8]]) {
    let mut body = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for filter in filters {
        bytes_field(filter, &mut body);
        body.push(1);
    }
    client.send(&packet(0x82, &body));
    let mut expected = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        expected.push(0);
    }
    expected.extend(std::iter::repeat_n(1, filters.len()));
    let read = client.read();
    assert_eq!(
        read,
        Read1::Packet(0x90, expected),
        "conformance-guard: wildcard-filters-granted"
    );
}

/// A QoS 1 PUBLISH of `topic` (raw bytes) with identifier `packet_id`.
fn publish_qos1(level: u8, topic: &[u8], packet_id: u16) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    body.extend_from_slice(b"payload");
    packet(0x32, &body)
}

/// The broker's answer to a packet it must refuse: a DISCONNECT with a
/// reason of at least 0x80 (MQTT 5), or a close.
fn refused(read: &Read1) -> bool {
    match read {
        Read1::Closed => true,
        Read1::Packet(0xe0, body) => body.first().is_some_and(|&reason| reason >= 0x80),
        Read1::Packet(..) => false,
    }
}

/// The cases of `answers` whose answer `refusal` does not accept.
fn not_refused<C>(answers: Vec<(C, Read1)>, refusal: fn(&Read1) -> bool) -> Vec<(C, Read1)> {
    answers
        .into_iter()
        .filter(|(_, read)| !refusal(read))
        .collect()
}

/// A connected client (both wildcard filters granted first, so the same
/// characters are shown valid in a Topic Filter) that sends a QoS 1 PUBLISH
/// of `topic`; returns the first packet read after it. The filters match none
/// of the topics: a broker that accepted one would answer it, and not read
/// back a name that its store refuses, which stops it before the answer.
fn publish_answer(level: u8, topic: &[u8]) -> Read1 {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"topic-names");
    subscribe(&mut client, level, 1, &[b"filter/+", b"filter/#"]);
    client.send(&publish_qos1(level, topic, 7));
    client.read()
}

// -- Topic Names ------------------------------------------------------------

/// The Topic Names of `names` that a PUBLISH is not refused for, each on a
/// connection of its own, with what was read.
fn names_not_refused(names: &[&[u8]]) -> Vec<(Vec<u8>, Read1)> {
    names
        .iter()
        .map(|name| (name.to_vec(), publish_answer(V5, name)))
        .filter(|(_, read)| !refused(read))
        .collect()
}

/// Topic Names holding `wildcard` as a last level, alone, as an inner
/// level, and inside a level.
fn wildcard_names(wildcard: char) -> [Vec<u8>; 4] {
    ["t/*", "*", "t/*/x", "t/a*"].map(|name| name.replace('*', &wildcard.to_string()).into_bytes())
}

#[test]
fn a_hash_in_a_topic_name_is_refused() {
    let names: Vec<Vec<u8>> = ['#', '+'].into_iter().flat_map(wildcard_names).collect();
    let accepted = names_not_refused(&names.iter().map(Vec::as_slice).collect::<Vec<_>>());
    assert!(
        accepted.is_empty(),
        "conformance-assert: hash-topic-name-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_plus_in_a_topic_name_is_refused_while_filters_hold_it() {
    let accepted = names_not_refused(&[b"t/+", b"+", b"t/+/x", b"t/a+", b"t/#"]);
    assert!(
        accepted.is_empty(),
        "conformance-assert: plus-topic-name-refused (not refused: {accepted:02x?})"
    );
}

/// A NUL inside a PUBLISH Topic Name and inside the Topic Filter of a
/// SUBSCRIBE and of an UNSUBSCRIBE, each on a connection of its own: the
/// first packet read after each.
fn nul_names_answered(level: u8) -> Vec<(&'static str, Read1)> {
    let name: &[u8] = b"t/a\0b";
    vec![
        ("PUBLISH", publish_answer(level, name)),
        (
            "SUBSCRIBE",
            answer(
                level,
                &packet(0x82, &list_body(level, &[], &[(name, Some(1))])),
            ),
        ),
        (
            "UNSUBSCRIBE",
            answer(
                level,
                &packet(0xa2, &list_body(level, &[], &[(name, None)])),
            ),
        ),
    ]
}

#[test]
fn a_nul_in_a_topic_name_is_refused() {
    let accepted = not_refused(nul_names_answered(V5), refused);
    assert!(
        accepted.is_empty(),
        "conformance-assert: nul-topic-name-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_nul_in_a_topic_name_is_closed() {
    let open = not_refused(nul_names_answered(V311), closed);
    assert!(
        open.is_empty(),
        "conformance-assert: legacy-nul-topic-name-closed (not closed: {open:02x?})"
    );
}

/// MQTT-1.5.5-1 for the Remaining Length: a PINGREQ whose length 0 is
/// written on two bytes (C0 80 00) is malformed; C0 00 gets a PINGRESP. So
/// is a QoS 1 PUBLISH whose length 127 takes two bytes, or 128 three; the
/// same PUBLISH with the shortest form is acknowledged.
#[test]
fn a_remaining_length_on_more_bytes_than_needed_is_refused() {
    let valid = answer(V5, &[0xc0, 0]);
    assert!(
        matches!(valid, Read1::Packet(0xd0, _)),
        "conformance-guard: valid-pingreq-answered ({valid:02x?})"
    );
    let read = answer(V5, &[0xc0, 0x80, 0x00]);
    assert!(
        refused(&read),
        "conformance-assert: noncanonical-remaining-length-refused ({read:02x?})"
    );
    for (length, shortest, longer) in [
        (127, &[0x7f][..], &[0xff, 0x00][..]),
        (128, &[0x80, 0x01], &[0x80, 0x81, 0x00]),
    ] {
        // Its topic fills the PUBLISH: 12 bytes are around it.
        let publish = publish_qos1(V5, &vec![b't'; length - 12], 7);
        let (head, body) = publish.split_at(1 + shortest.len());
        assert!(
            head[1..] == *shortest && body.len() == length,
            "conformance-guard: remaining-length-{length}"
        );
        let valid = answer(V5, &publish);
        assert!(
            matches!(valid, Read1::Packet(0x40, _)),
            "conformance-guard: valid-publish-answered ({length}: {valid:02x?})"
        );
        let read = answer(V5, &[&[0x32], longer, body].concat());
        assert!(
            refused(&read),
            "conformance-assert: noncanonical-remaining-length-refused ({length}: {read:02x?})"
        );
    }
}

/// MQTT-1.5.5-1 for a Variable Byte Integer inside a packet: a PUBLISH whose
/// Property Length 0 is written on two bytes (80 00) is malformed, and so is
/// one whose Property Length 127 takes two bytes, or 128 three. The same
/// PUBLISH with the shortest form is acknowledged.
#[test]
fn a_property_length_on_more_bytes_than_needed_is_refused() {
    let publish = |property_length: &[u8], properties: &[u8]| {
        let mut body = Vec::new();
        bytes_field(b"q/t", &mut body);
        body.extend_from_slice(&7u16.to_be_bytes());
        body.extend_from_slice(property_length);
        body.extend_from_slice(properties);
        body.extend_from_slice(b"payload");
        answer(V5, &packet(0x32, &body))
    };
    for (length, shortest, longer) in [
        (0, &[0x00][..], &[0x80, 0x00][..]),
        (127, &[0x7f], &[0xff, 0x00]),
        (128, &[0x80, 0x01], &[0x80, 0x81, 0x00]),
    ] {
        // One User Property fills them: 6 bytes are around its value.
        let mut properties = Vec::new();
        if length > 0 {
            properties.push(0x26);
            bytes_field(b"n", &mut properties);
            bytes_field(&vec![b'v'; length - 6], &mut properties);
        }
        assert_eq!(
            properties.len(),
            length,
            "conformance-guard: property-length"
        );
        let valid = publish(shortest, &properties);
        assert!(
            matches!(valid, Read1::Packet(0x40, _)),
            "conformance-guard: valid-publish-answered ({length}: {valid:02x?})"
        );
        let read = publish(longer, &properties);
        assert!(
            refused(&read),
            "conformance-assert: noncanonical-property-length-refused ({length}: {read:02x?})"
        );
    }
}

#[test]
fn an_ill_formed_utf8_topic_name_is_refused() {
    let valid = answer(V5, &publish_qos1(V5, b"t/x", 3));
    assert!(
        matches!(valid, Read1::Packet(0x40, _)),
        "conformance-guard: valid-publish-answered ({valid:02x?})"
    );
    // Outbound layout check: a forwarded QoS 1 PUBLISH carries its length-prefixed
    // UTF-8 Topic Name first, followed by its non-zero Packet Identifier,
    // property length, and payload.
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"topic-utf8-sub");
    subscriber.send(&packet(0x82, &list_body(V5, &[], &[(b"t/#", Some(1))])));
    assert_eq!(
        subscriber.read(),
        granted_qos1(V5),
        "conformance-guard: topic-utf8-subscribed"
    );
    let mut publisher = connected(&broker, V5, b"topic-utf8-pub");
    for (id, topic) in [(11u16, &b"t/x"[..]), (12, &b"t/\xc3\xa9"[..])] {
        publisher.send(&publish_qos1(V5, topic, id));
        assert!(
            matches!(publisher.read(), Read1::Packet(0x40, _)),
            "conformance-guard: topic-utf8-puback ({id})"
        );
        let read = subscriber.read();
        let Read1::Packet(first, body) = &read else {
            panic!("conformance-guard: topic-utf8-forwarded ({read:02x?})");
        };
        let n = topic.len();
        assert!(
            *first >> 4 == 3
                && (*first >> 1) & 3 == 1
                && body.len() == 2 + n + 2 + 1 + b"payload".len()
                && body[..2] == (n as u16).to_be_bytes()
                && &body[2..2 + n] == topic
                && body[2 + n..4 + n] != [0, 0]
                && body[4 + n] == 0
                && &body[5 + n..] == b"payload",
            "conformance-assert: topic-name-utf8 (forwarded layout for {topic:02x?}: {read:02x?})"
        );
        subscriber.send(&packet(0x40, &body[2 + n..4 + n]));
    }
    // The fields of the valid PUBLISH with the identifier first. Read with
    // the Topic Name first, as the layout requires, its Topic Name is
    // 00 03 74: a NUL and a control character.
    let mut reordered = 3u16.to_be_bytes().to_vec();
    bytes_field(b"t/x", &mut reordered);
    reordered.push(0);
    reordered.extend_from_slice(b"payload");
    let accepted = not_refused(
        vec![
            ("ill-formed UTF-8", publish_answer(V5, b"t/\xff")),
            ("surrogate", publish_answer(V5, b"t/\xed\xa0\x80")),
            (
                "identifier before the Topic Name",
                answer(V5, &packet(0x32, &reordered)),
            ),
        ],
        refused,
    );
    assert!(
        accepted.is_empty(),
        "conformance-assert: topic-name-utf8 (not refused: {accepted:02x?})"
    );
}

#[test]
fn legacy_wildcards_in_a_topic_name_are_closed() {
    for topic in [&b"t/#"[..], &b"t/+"[..]] {
        let read = publish_answer(V311, topic);
        assert_eq!(
            read,
            Read1::Closed,
            "conformance-assert: legacy-wildcard-topic-name-closed ({:?})",
            String::from_utf8_lossy(topic)
        );
    }
}

// -- Reserved flags of a received fixed header ---------------------------

/// A connected client sends `bytes`; returns the first packet read after.
fn answer(level: u8, bytes: &[u8]) -> Read1 {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"reserved-flags");
    client.send(bytes);
    client.read()
}

/// A connected client sends `bytes`; returns the first packet read after
/// and whether the connection is then closed, observed passively within
/// 3 s (nothing more is sent, so nothing else can cause the close).
fn answer_then_closed(level: u8, bytes: &[u8]) -> (Read1, bool) {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"reserved-flags");
    client.send(bytes);
    let first = client.read();
    let closed = first == Read1::Closed || client.closed_within(Duration::from_secs(3));
    (first, closed)
}

/// An MQTT 5 refusal of a malformed packet: a DISCONNECT 0x81 (Malformed
/// Packet; no other reason, such as Not Authorized) then the close, or the
/// close at once.
fn refused_then_closed(read: &Read1, closed: bool) -> bool {
    (*read == Read1::Closed
        || matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x81)))
        && closed
}

/// An MQTT 3.1.1 refusal: the close at once, with no packet before it.
fn closed_at_once(read: &Read1, _closed: bool) -> bool {
    closed(read)
}

#[test]
fn a_pubrel_with_flags_0000_is_refused() {
    // The valid control: flags 0010 is answered by a PUBCOMP; then each of
    // the 15 other values is refused and the connection closed.
    let accepted = wrong_flags_table(
        V5,
        0x62,
        &EVERY_BUT_0010,
        &[0, 9],
        0x70,
        refused_then_closed,
    );
    assert!(
        accepted.is_empty(),
        "conformance-assert: pubrel-flags-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_pubrel_with_flags_1010_is_closed() {
    let accepted = wrong_flags_table(V311, 0x62, &NOT_0010, &[0, 9], 0x70, closed_at_once);
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-pubrel-flags-closed (not closed: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_subscribe_with_flags_0000_is_closed() {
    let mut body = 5u16.to_be_bytes().to_vec();
    bytes_field(b"s/t", &mut body);
    body.push(1);
    let accepted = wrong_flags_table(V311, 0x82, &NOT_0010, &body, 0x90, closed_at_once);
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-reserved-flags-closed (not closed: {accepted:02x?})"
    );
}

// -- Fixed-header flags the broker writes --------------------------------

/// Drives one connection through every control packet a server writes on
/// it and returns the first byte of each, by packet type.
fn emitted_first_bytes(level: u8) -> Vec<(u8, u8)> {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&packet(0x10, &connect_body(level, 0x02, b"emitted", &[])));
    let mut seen = Vec::new();
    let mut note = |read: &Read1| -> (u8, Vec<u8>) {
        match read {
            Read1::Packet(first, body) => {
                seen.push((first >> 4, *first));
                (*first, body.clone())
            }
            Read1::Closed => panic!("conformance-guard: emitted-session-open"),
        }
    };
    let (first, _) = note(&client.read());
    assert_eq!(first >> 4, 2, "conformance-guard: emitted-connack");
    let props = |body: &mut Vec<u8>| {
        if level == V5 {
            body.push(0);
        }
    };
    // SUBSCRIBE at QoS 2 -> SUBACK.
    let mut body = 1u16.to_be_bytes().to_vec();
    props(&mut body);
    bytes_field(b"e/t", &mut body);
    body.push(2);
    client.send(&packet(0x82, &body));
    note(&client.read());
    // QoS 1 PUBLISH -> PUBACK.
    let mut body = Vec::new();
    bytes_field(b"x/none", &mut body);
    body.extend_from_slice(&2u16.to_be_bytes());
    props(&mut body);
    client.send(&packet(0x32, &body));
    note(&client.read());
    // QoS 2 PUBLISH to its own subscription -> PUBREC; PUBREL -> PUBCOMP,
    // and the delivery: PUBLISH, then PUBREC -> PUBREL.
    let mut body = Vec::new();
    bytes_field(b"e/t", &mut body);
    body.extend_from_slice(&3u16.to_be_bytes());
    props(&mut body);
    body.extend_from_slice(b"qos2");
    client.send(&packet(0x34, &body));
    let (first, _) = note(&client.read());
    assert_eq!(first >> 4, 5, "conformance-guard: emitted-pubrec");
    client.send(&[0x62, 2, 0, 3]);
    let mut delivery = None;
    let mut pubcomp = false;
    while delivery.is_none() || !pubcomp {
        let (first, body) = note(&client.read());
        match first >> 4 {
            3 => delivery = Some([body[5], body[6]]),
            7 => pubcomp = true,
            _ => panic!("conformance-guard: emitted-exchange ({first:#04x})"),
        }
    }
    let id = delivery.unwrap();
    client.send(&[0x50, 2, id[0], id[1]]);
    let (first, _) = note(&client.read());
    assert_eq!(first >> 4, 6, "conformance-guard: emitted-pubrel");
    client.send(&[0x70, 2, id[0], id[1]]);
    // UNSUBSCRIBE -> UNSUBACK; PINGREQ -> PINGRESP.
    let mut body = 4u16.to_be_bytes().to_vec();
    props(&mut body);
    bytes_field(b"e/t", &mut body);
    client.send(&packet(0xa2, &body));
    note(&client.read());
    client.send(&[0xc0, 0]);
    note(&client.read());
    if level == V5 {
        // A refused packet -> DISCONNECT.
        client.send(&[0xc0, 1, 0]);
        note(&client.read());
    }
    seen
}

/// The fixed-header first byte the statement requires of each control
/// packet type a server writes (PUBLISH: the received QoS 2 delivery).
fn required(kind: u8) -> u8 {
    match kind {
        3 => 0x34,
        6 => 0x62,
        _ => kind << 4,
    }
}

#[test]
fn every_written_control_packet_has_its_required_flags() {
    let seen = emitted_first_bytes(V5);
    let kinds: Vec<u8> = seen.iter().map(|(kind, _)| *kind).collect();
    for kind in [2, 9, 4, 5, 3, 7, 6, 11, 13, 14] {
        assert!(
            kinds.contains(&kind),
            "conformance-guard: emitted-all ({seen:02x?})"
        );
    }
    assert!(
        seen.iter().all(|&(kind, first)| first == required(kind)),
        "conformance-assert: written-flags ({seen:02x?})"
    );
}

#[test]
fn every_written_legacy_control_packet_has_its_required_flags() {
    let seen = emitted_first_bytes(V311);
    let kinds: Vec<u8> = seen.iter().map(|(kind, _)| *kind).collect();
    for kind in [2, 9, 4, 5, 3, 7, 6, 11, 13] {
        assert!(
            kinds.contains(&kind),
            "conformance-guard: emitted-all ({seen:02x?})"
        );
    }
    assert!(
        seen.iter().all(|&(kind, first)| first == required(kind)),
        "conformance-assert: legacy-written-flags ({seen:02x?})"
    );
}

// -- Slice 5: QoS 3, SUBSCRIBE / UNSUBSCRIBE / AUTH rules ----------------

/// The body of a SUBSCRIBE (options given) or an UNSUBSCRIBE (options
/// `None`) of identifier 5 at `level`, with the MQTT 5 property bytes
/// `properties`.
fn list_body(level: u8, properties: &[u8], filters: &[(&[u8], Option<u8>)]) -> Vec<u8> {
    let mut body = 5u16.to_be_bytes().to_vec();
    if level == V5 {
        varint(properties.len(), &mut body);
        body.extend_from_slice(properties);
    }
    for (filter, options) in filters {
        bytes_field(filter, &mut body);
        if let Some(options) = options {
            body.push(*options);
        }
    }
    body
}

/// A refusal that reports a Protocol Error: a close, or (MQTT 5) a
/// DISCONNECT 0x82 before it, not another reason.
fn protocol_error(read: &Read1) -> bool {
    matches!(read, Read1::Closed)
        || matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x82))
}

/// A misplaced wildcard makes the Topic Filter malformed, not "correctly
/// formed but not allowed" (SUBACK 0x8F): at level 5 a Protocol Error
/// (a DISCONNECT 0x82 or a close), at level 4 a protocol violation that
/// closes the connection (MQTT 3.1.1 MQTT-4.8.0-1), not a SUBACK 0x80.
fn not_granted(read: &Read1) -> bool {
    protocol_error(read)
}

#[test]
fn a_publish_with_qos_bits_11_is_refused() {
    let valid = answer(V5, &publish_qos1(V5, b"q/t", 7));
    assert!(
        matches!(valid, Read1::Packet(0x40, _)),
        "conformance-guard: valid-publish-answered ({valid:02x?})"
    );
    let mut bytes = publish_qos1(V5, b"q/t", 7);
    bytes[0] = 0x36;
    let read = answer(V5, &bytes);
    assert!(
        refused(&read),
        "conformance-assert: qos3-refused ({read:02x?})"
    );
}

#[test]
fn a_legacy_publish_with_qos_bits_11_is_closed() {
    let valid = answer(V311, &publish_qos1(V311, b"q/t", 7));
    assert!(
        matches!(valid, Read1::Packet(0x40, _)),
        "conformance-guard: valid-publish-answered ({valid:02x?})"
    );
    let mut bytes = publish_qos1(V311, b"q/t", 7);
    bytes[0] = 0x36;
    let read = answer(V311, &bytes);
    assert_eq!(
        read,
        Read1::Closed,
        "conformance-assert: legacy-qos3-closed"
    );
}

/// Fixed-header flags that are not the required 0010, chosen so that each
/// partial check lets one of them through: 0000 passes a check that ignores
/// bit 1, 0011, 0110, 1010 and 1110 pass a check of bit 1 alone.
const NOT_0010: [u8; 5] = [0x0, 0x3, 0x6, 0xa, 0xe];

/// Every fixed-header flag value but the required 0010.
const EVERY_BUT_0010: [u8; 15] = [
    0x0, 0x1, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xf,
];

/// After the valid packet `first`/`body` is answered by `answer_type`
/// (guard), the same body under every flag value of `wrong`: the values
/// whose answer `refusal` does not accept, with what was read.
fn wrong_flags_table(
    level: u8,
    first: u8,
    wrong: &[u8],
    body: &[u8],
    answer_type: u8,
    refusal: fn(&Read1, bool) -> bool,
) -> Vec<(u8, Read1, bool)> {
    let valid = answer(level, &packet(first, body));
    assert!(
        matches!(valid, Read1::Packet(kind, _) if kind == answer_type),
        "conformance-guard: valid-packet-answered ({valid:02x?})"
    );
    wrong
        .iter()
        .map(|flags| {
            let (read, closed) = answer_then_closed(level, &packet((first & 0xf0) | flags, body));
            (*flags, read, closed)
        })
        .filter(|(_, read, closed)| !refusal(read, *closed))
        .collect()
}

fn closed(read: &Read1) -> bool {
    *read == Read1::Closed
}

#[test]
fn a_subscribe_with_flags_0011_is_refused() {
    let body = list_body(V5, &[], &[(b"s/t", Some(1))]);
    let accepted = wrong_flags_table(V5, 0x82, &EVERY_BUT_0010, &body, 0x90, refused_then_closed);
    assert!(
        accepted.is_empty(),
        "conformance-assert: subscribe-flags-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_subscribe_with_flags_1010_is_closed() {
    let body = list_body(V311, &[], &[(b"s/t", Some(1))]);
    let accepted = wrong_flags_table(V311, 0x82, &NOT_0010, &body, 0x90, closed_at_once);
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-subscribe-flags-closed (not closed: {accepted:02x?})"
    );
}

#[test]
fn an_unsubscribe_with_flags_0011_is_refused() {
    let body = list_body(V5, &[], &[(b"s/t", None)]);
    let accepted = wrong_flags_table(V5, 0xa2, &EVERY_BUT_0010, &body, 0xb0, refused_then_closed);
    assert!(
        accepted.is_empty(),
        "conformance-assert: unsubscribe-flags-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_unsubscribe_with_flags_0000_is_closed() {
    let body = list_body(V311, &[], &[(b"s/t", None)]);
    let accepted = wrong_flags_table(V311, 0xa2, &NOT_0010, &body, 0xb0, closed_at_once);
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-unsubscribe-flags-closed (not closed: {accepted:02x?})"
    );
}

#[test]
fn an_auth_with_flags_0001_is_refused_as_malformed() {
    // Reason 0x18 (Continue authentication), no property. The connection
    // negotiated no Authentication Method, so even a well-formed AUTH is a
    // Protocol Error (control: flags 0000, DISCONNECT 0x82). Each of the 15
    // other flag values makes the fixed header malformed whatever the
    // authentication state: a DISCONNECT 0x81, not the 0x82 of the
    // well-formed one and not a silent close, then the close.
    let (control, control_closed) = answer_then_closed(V5, &[0xf0, 2, 0x18, 0]);
    assert!(
        matches!(&control, Read1::Packet(0xe0, body) if body.first() == Some(&0x82))
            && control_closed,
        "conformance-guard: well-formed-auth-protocol-error ({control:02x?}, closed {control_closed})"
    );
    let accepted: Vec<_> = (0x1u8..=0xf)
        .map(|flags| {
            let (read, closed) = answer_then_closed(V5, &[0xf0 | flags, 2, 0x18, 0]);
            (flags, read, closed)
        })
        .filter(|(_, read, closed)| {
            !(matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x81)) && *closed)
        })
        .collect();
    assert!(
        accepted.is_empty(),
        "conformance-assert: auth-flags-malformed (not malformed: {accepted:02x?})"
    );
}

/// After a SUBSCRIBE (`subscribe`, each filter at QoS 1) or an
/// UNSUBSCRIBE of two valid filters is answered (guard), an ill-formed
/// UTF-8 filter as the only one and as the second behind a valid one: the
/// first packet read after each.
fn ill_formed_filters_answered(level: u8, subscribe: bool) -> Vec<(&'static str, Read1)> {
    let (first, ack) = if subscribe {
        (0x82, 0x90)
    } else {
        (0xa2, 0xb0)
    };
    let request = |filters: &[&[u8]]| {
        let filters: Vec<_> = filters
            .iter()
            .map(|filter| (*filter, subscribe.then_some(1u8)))
            .collect();
        packet(first, &list_body(level, &[], &filters))
    };
    let valid = answer(level, &request(&[&b"s/a"[..], b"s/b"]));
    assert!(
        matches!(valid, Read1::Packet(kind, _) if kind == ack),
        "conformance-guard: valid-filters-answered ({valid:02x?})"
    );
    vec![
        ("only filter", answer(level, &request(&[&b"s/\xff"[..]]))),
        (
            "second filter",
            answer(level, &request(&[&b"s/a"[..], b"s/\xff"])),
        ),
    ]
}

#[test]
fn an_ill_formed_utf8_subscribe_filter_is_refused() {
    let mut answers = ill_formed_filters_answered(V5, true);
    let surrogate = list_body(V5, &[], &[(b"s/\xed\xa0\x80", Some(1))]);
    answers.push(("surrogate", answer(V5, &packet(0x82, &surrogate))));
    let accepted = not_refused(answers, refused);
    assert!(
        accepted.is_empty(),
        "conformance-assert: subscribe-filter-utf8 (not refused: {accepted:02x?})"
    );
}

#[test]
fn an_ill_formed_utf8_unsubscribe_filter_is_refused() {
    let mut answers = ill_formed_filters_answered(V5, false);
    let surrogate = list_body(V5, &[], &[(b"s/\xed\xa0\x80", None)]);
    answers.push(("surrogate", answer(V5, &packet(0xa2, &surrogate))));
    let accepted = not_refused(answers, refused);
    assert!(
        accepted.is_empty(),
        "conformance-assert: unsubscribe-filter-utf8 (not refused: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_ill_formed_utf8_subscribe_filter_is_closed() {
    let mut answers = ill_formed_filters_answered(V311, true);
    let surrogate = list_body(V311, &[], &[(b"s/\xed\xa0\x80", Some(1))]);
    answers.push(("surrogate", answer(V311, &packet(0x82, &surrogate))));
    let open = not_refused(answers, closed);
    assert!(
        open.is_empty(),
        "conformance-assert: legacy-subscribe-filter-utf8 (not closed: {open:02x?})"
    );
}

#[test]
fn a_legacy_ill_formed_utf8_unsubscribe_filter_is_closed() {
    let mut answers = ill_formed_filters_answered(V311, false);
    let surrogate = list_body(V311, &[], &[(b"s/\xed\xa0\x80", None)]);
    answers.push(("surrogate", answer(V311, &packet(0xa2, &surrogate))));
    // Insert a 0x00 padding byte between two valid filters: a decoder that
    // packs filters contiguously must close the connection rather than skip it.
    let mut padded = 5u16.to_be_bytes().to_vec();
    bytes_field(b"s/a", &mut padded);
    padded.push(0x00);
    bytes_field(b"s/b", &mut padded);
    answers.push((
        "padded between filters",
        answer(V311, &packet(0xa2, &padded)),
    ));
    let open = not_refused(answers, closed);
    assert!(
        open.is_empty(),
        "conformance-assert: legacy-unsubscribe-filter-utf8 (not closed: {open:02x?})"
    );
}

/// A SUBSCRIBE without any filter, and one whose only filter ends where
/// its Subscription Options should follow: the first packet read after
/// each, on a connection of its own.
fn subscribes_without_a_filter_answered(level: u8) -> [Read1; 2] {
    [
        answer(level, &packet(0x82, &list_body(level, &[], &[]))),
        answer(
            level,
            &packet(0x82, &list_body(level, &[], &[(b"s/t", None)])),
        ),
    ]
}

#[test]
fn a_subscribe_without_a_filter_is_refused() {
    let [empty, without_options] = subscribes_without_a_filter_answered(V5);
    let one_filter = subscribe_answer(V5, "s/t");
    // The filter without its options is a Malformed Packet, not a
    // Protocol Error; the same filter with its options byte is accepted at the
    // minimum of one pair.
    assert!(
        protocol_error(&empty) && refused(&without_options) && one_filter == granted_qos1(V5),
        "conformance-assert: empty-subscribe-refused (no filter: {empty:02x?}; a filter without its options: {without_options:02x?}; one complete pair: {one_filter:02x?})"
    );
}

#[test]
fn an_unsubscribe_without_a_filter_is_refused() {
    let read = answer(V5, &packet(0xa2, &list_body(V5, &[], &[])));
    assert!(
        protocol_error(&read),
        "conformance-assert: empty-unsubscribe-refused ({read:02x?})"
    );
}

#[test]
fn a_legacy_subscribe_without_a_filter_is_closed() {
    let answers = subscribes_without_a_filter_answered(V311);
    let one_filter = subscribe_answer(V311, "s/t");
    assert!(
        answers.iter().all(closed) && one_filter == granted_qos1(V311),
        "conformance-assert: legacy-empty-subscribe-closed (no filter, then a filter without its QoS: {answers:02x?}; one complete pair: {one_filter:02x?})"
    );
}

#[test]
fn a_legacy_unsubscribe_without_a_filter_is_closed() {
    let read = answer(V311, &packet(0xa2, &list_body(V311, &[], &[])));
    assert_eq!(
        read,
        Read1::Closed,
        "conformance-assert: legacy-empty-unsubscribe-closed"
    );
}

#[test]
fn no_local_on_a_shared_filter_is_a_protocol_error() {
    let read = answer(
        V5,
        &packet(0x82, &list_body(V5, &[], &[(b"$share/g/t", Some(0x05))])),
    );
    assert!(
        protocol_error(&read),
        "conformance-assert: shared-no-local-protocol-error ({read:02x?})"
    );
}

/// The answer to a SUBSCRIBE of `filter` at QoS 1, on a connection of its
/// own.
fn subscribe_answer(level: u8, filter: &str) -> Read1 {
    answer(
        level,
        &packet(
            0x82,
            &list_body(level, &[], &[(filter.as_bytes(), Some(1))]),
        ),
    )
}

/// The SUBACK granting QoS 1 to the one filter of `subscribe_answer`.
fn granted_qos1(level: u8) -> Read1 {
    Read1::Packet(
        0x90,
        if level == V5 {
            vec![0, 5, 0, 1]
        } else {
            vec![0, 5, 1]
        },
    )
}

/// After `#` alone and as the last level are granted (guard), a `#` that
/// is not the last level, or does not fill its level: the filters whose
/// answer `not_granted` does not accept.
fn misplaced_hashes_granted(level: u8) -> Vec<(&'static str, Read1)> {
    for filter in ["#", "a/#"] {
        let read = subscribe_answer(level, filter);
        assert_eq!(
            read,
            granted_qos1(level),
            "conformance-guard: valid-hash-granted ({filter:?})"
        );
    }
    let answers = ["a/#/b", "#/b", "a#", "a/b#", "#x", "a/#x"]
        .into_iter()
        .map(|filter| (filter, subscribe_answer(level, filter)))
        .collect();
    let refusal = if level == V5 { not_granted } else { closed };
    not_refused(answers, refusal)
}

#[test]
fn a_misplaced_hash_in_a_filter_is_not_granted() {
    let granted = misplaced_hashes_granted(V5);
    assert!(
        granted.is_empty(),
        "conformance-assert: misplaced-hash-refused (not refused: {granted:02x?})"
    );
}

#[test]
fn a_plus_not_filling_its_level_is_not_granted() {
    for filter in [&b"a/b+"[..], &b"+a/b"[..], &b"a/+b/c"[..]] {
        let read = answer(V5, &packet(0x82, &list_body(V5, &[], &[(filter, Some(1))])));
        assert!(
            not_granted(&read),
            "conformance-assert: misplaced-plus-refused ({:?}: {read:02x?})",
            String::from_utf8_lossy(filter)
        );
    }
}

#[test]
fn a_legacy_misplaced_hash_in_a_filter_is_not_granted() {
    let granted = misplaced_hashes_granted(V311);
    assert!(
        granted.is_empty(),
        "conformance-assert: legacy-misplaced-hash-refused (not refused: {granted:02x?})"
    );
}

#[test]
fn a_legacy_plus_not_filling_its_level_is_not_granted() {
    for filter in [&b"a/b+"[..], &b"+a/b"[..], &b"a/+b/c"[..]] {
        let read = answer(
            V311,
            &packet(0x82, &list_body(V311, &[], &[(filter, Some(1))])),
        );
        assert!(
            not_granted(&read),
            "conformance-assert: legacy-misplaced-plus-refused ({:?}: {read:02x?})",
            String::from_utf8_lossy(filter)
        );
    }
}

#[test]
fn a_share_name_with_a_wildcard_is_a_protocol_error() {
    // The well-formed shared filter is refused as unsupported (0x9E).
    let valid = subscribe_answer(V5, "$share/g/t");
    assert!(
        matches!(&valid, Read1::Packet(0xe0, body) if body.first() == Some(&0x9e)),
        "conformance-guard: shared-subscriptions-unsupported ({valid:02x?})"
    );
    // A ShareName holding a wildcard, a ShareName with no `/` after it,
    // a `/` with no Topic Filter after it, and a malformed Topic Filter suffix.
    let answers = [
        "$share/g+/t",
        "$share/#/t",
        "$share/g",
        "$share/g/",
        "$share/g/a/#/b",
    ]
    .into_iter()
    .map(|filter| (filter, subscribe_answer(V5, filter)))
    .collect();
    let accepted = not_refused(answers, protocol_error);
    assert!(
        accepted.is_empty(),
        "conformance-assert: share-name-wildcard-refused (not refused: {accepted:02x?})"
    );
}

#[test]
fn an_empty_share_name_is_a_protocol_error() {
    let empty = subscribe_answer(V5, "$share//t");
    // A 1-character ShareName is a well-formed shared filter and must receive
    // the profile's unsupported-shared-subscription refusal (0x9E), distinct
    // from the empty-ShareName Protocol Error.
    let one_char_shared = subscribe_answer(V5, "$share/g/t");
    // The prefix is exactly `$share/`: another case is an ordinary Topic
    // Filter, granted, where a shared one is refused (0x9E) or, with an
    // empty ShareName, a Protocol Error.
    let misread: Vec<_> = ["$Share/g/t", "$Share//t"]
        .into_iter()
        .map(|filter| (filter, subscribe_answer(V5, filter)))
        .filter(|(_, read)| *read != granted_qos1(V5))
        .collect();
    assert!(
        protocol_error(&empty)
            && matches!(&one_char_shared, Read1::Packet(0xe0, body) if body.first() == Some(&0x9e))
            && misread.is_empty(),
        "conformance-assert: share-name-empty-refused (empty ShareName: {empty:02x?}; 1-char ShareName: {one_char_shared:02x?}; ordinary filters not granted: {misread:02x?})"
    );
}

#[test]
fn an_ill_formed_utf8_user_property_is_refused() {
    // Each string ill-formed alone: a byte no UTF-8 text holds, then a NUL,
    // well-formed UTF-8 that MQTT forbids.
    let pairs: [(&[u8], &[u8]); 4] = [
        (b"k", b"v\xff"),
        (b"k\xff", b"v"),
        (b"k", b"v\0w"),
        (b"k\0l", b"v"),
    ];
    let answers = pairs
        .into_iter()
        .map(|(key, value)| {
            let mut properties = vec![0x26];
            bytes_field(key, &mut properties);
            bytes_field(value, &mut properties);
            let read = answer(
                V5,
                &packet(0x82, &list_body(V5, &properties, &[(b"s/t", Some(1))])),
            );
            ((key, value), read)
        })
        .collect();
    let accepted = not_refused(answers, refused);
    assert!(
        accepted.is_empty(),
        "conformance-assert: user-property-utf8 (not refused: {accepted:02x?})"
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
