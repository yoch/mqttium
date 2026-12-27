//! Acknowledgements the broker writes, read on the wire (slice 5 of lot
//! 13), at level 5 and at level 4: the Packet Identifier of a SUBACK and an
//! UNSUBACK, the order of UNSUBACK Reason Codes, the Reason Code of a
//! PUBREL, and the diagnostic properties of a PUBREL, a PUBCOMP and an
//! UNSUBACK under the client's Maximum Packet Size, and those of the
//! packets that open, grant and end: CONNACK, SUBACK and DISCONNECT.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. Every expected packet is answered by the
//! broker at once to the request that precedes it; no absence is inferred
//! from a silent read.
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

    fn start_with(options: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-acks-wire-{}-{}",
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
        command.args(options);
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

/// The Maximum Packet Size the diagnostic witness announces: the smallest
/// that admits the 24-byte success CONNACK.
const CAP: u32 = 24;

/// A connected client at `level`; at level 5 with Maximum Packet Size
/// `cap` when one is given.
fn connected(broker: &Broker, level: u8, client_id: &[u8], cap: Option<u32>) -> Client {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(level);
    body.push(0x02);
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == V5 {
        match cap {
            Some(cap) => {
                body.push(5);
                body.push(0x27);
                body.extend_from_slice(&cap.to_be_bytes());
            }
            None => body.push(0),
        }
    }
    bytes_field(client_id, &mut body);
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &body));
    let first = client.read();
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0),
        "conformance-guard: connected ({first:02x?})"
    );
    client
}

/// The body of a SUBSCRIBE (options given) or an UNSUBSCRIBE (`None`).
fn list_body(level: u8, packet_id: u16, filters: &[(&[u8], Option<u8>)]) -> Vec<u8> {
    let mut body = packet_id.to_be_bytes().to_vec();
    if level == V5 {
        body.push(0);
    }
    for (filter, options) in filters {
        bytes_field(filter, &mut body);
        if let Some(options) = options {
            body.push(*options);
        }
    }
    body
}

fn identifier(read: &Read1) -> Option<u16> {
    match read {
        Read1::Packet(_, body) if body.len() >= 2 => Some(u16::from_be_bytes([body[0], body[1]])),
        _ => None,
    }
}

fn check_identifiers(level: u8) -> (Read1, Read1) {
    let broker = Broker::start();
    let mut client = connected(&broker, level, b"identifiers", None);
    client.send(&packet(
        0x82,
        &list_body(level, 0x1234, &[(b"i/t", Some(1))]),
    ));
    let suback = client.read();
    assert!(
        matches!(suback, Read1::Packet(0x90, _)),
        "conformance-guard: suback ({suback:02x?})"
    );
    client.send(&packet(0xa2, &list_body(level, 0x4321, &[(b"i/t", None)])));
    let unsuback = client.read();
    assert!(
        matches!(unsuback, Read1::Packet(0xb0, _)),
        "conformance-guard: unsuback ({unsuback:02x?})"
    );
    (suback, unsuback)
}

#[test]
fn suback_and_unsuback_carry_the_identifier_of_their_request() {
    let (suback, unsuback) = check_identifiers(V5);
    assert_eq!(
        identifier(&suback),
        Some(0x1234),
        "conformance-assert: suback-identifier ({suback:02x?})"
    );
    assert_eq!(
        identifier(&unsuback),
        Some(0x4321),
        "conformance-assert: unsuback-identifier ({unsuback:02x?})"
    );
}

#[test]
fn legacy_suback_and_unsuback_carry_the_identifier_of_their_request() {
    let (suback, unsuback) = check_identifiers(V311);
    assert_eq!(
        identifier(&suback),
        Some(0x1234),
        "conformance-assert: legacy-suback-identifier ({suback:02x?})"
    );
    assert_eq!(
        identifier(&unsuback),
        Some(0x4321),
        "conformance-assert: legacy-unsuback-identifier ({unsuback:02x?})"
    );
}

#[test]
fn unsuback_reason_codes_follow_the_order_of_the_filters() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"order", None);
    client.send(&packet(
        0x82,
        &list_body(V5, 1, &[(b"o/1", Some(1)), (b"o/3", Some(1))]),
    ));
    let suback = client.read();
    assert_eq!(
        suback,
        Read1::Packet(0x90, vec![0, 1, 0, 1, 1]),
        "conformance-guard: subscribed"
    );
    client.send(&packet(
        0xa2,
        &list_body(V5, 2, &[(b"o/1", None), (b"o/2", None)]),
    ));
    let unsuback = client.read();
    assert_eq!(
        unsuback,
        Read1::Packet(0xb0, vec![0, 2, 0, 0x00, 0x11]),
        "conformance-assert: unsuback-order (o/1 subscribed, o/2 not)"
    );
    client.send(&packet(
        0xa2,
        &list_body(V5, 3, &[(b"o/4", None), (b"o/3", None)]),
    ));
    let reversed = client.read();
    assert_eq!(
        reversed,
        Read1::Packet(0xb0, vec![0, 3, 0, 0x11, 0x00]),
        "conformance-assert: unsuback-order (o/4 not subscribed, o/3 subscribed)"
    );
}

/// The answer to an UNSUBSCRIBE says what the session had when it left, a
/// SUBSCRIBE that is still in the store included.
#[test]
fn an_unsubscribe_sent_right_behind_its_subscribe_finds_the_filter() {
    let broker = Broker::start();
    let mut client = connected(&broker, V5, b"behind", None);
    let away = |id| packet(0xa2, &list_body(V5, id, &[(b"o/5", None), (b"o/6", None)]));
    client.send(
        &[
            packet(0x82, &list_body(V5, 1, &[(b"o/5", Some(1))])),
            away(2),
            away(3),
        ]
        .concat(),
    );
    assert_eq!(client.read(), Read1::Packet(0x90, vec![0, 1, 0, 1]));
    assert_eq!(client.read(), Read1::Packet(0xb0, vec![0, 2, 0, 0, 0x11]));
    assert_eq!(
        client.read(),
        Read1::Packet(0xb0, vec![0, 3, 0, 0x11, 0x11])
    );
}

/// Decodes an MQTT Variable Byte Integer (1..=4 bytes) from the start of
/// `bytes`, returning `(value, bytes_consumed)`.
fn read_varint(bytes: &[u8]) -> Option<(usize, usize)> {
    let mut value = 0usize;
    let mut shift = 0u32;
    for (index, &byte) in bytes.iter().take(4).enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((value, index + 1));
        }
        shift += 7;
    }
    None
}

/// The diagnostic properties of a received MQTT 5 acknowledgement, starting at
/// `at` in its body: a full Variable Byte Integer Property Length followed by
/// properties. Returns `(property_ids, end_offset)`, or `None` if the property
/// length or a string inside it is truncated or malformed.
fn diagnostics(body: &[u8], at: usize) -> Option<(Vec<u8>, usize)> {
    let mut found = Vec::new();
    if at >= body.len() {
        return Some((found, body.len()));
    }
    let (length, used) = read_varint(&body[at..])?;
    let mut i = at.checked_add(used)?;
    let end = i.checked_add(length)?;
    if end > body.len() {
        return None;
    }
    let string = |pos: usize| -> Option<usize> {
        let len = usize::from(u16::from_be_bytes([*body.get(pos)?, *body.get(pos + 1)?]));
        let next = pos.checked_add(2)?.checked_add(len)?;
        (next <= end).then_some(next)
    };
    while i < end {
        match body[i] {
            0x1f => {
                found.push(0x1f);
                i = string(i + 1)?;
            }
            0x26 => {
                found.push(0x26);
                i = string(i + 1).and_then(string)?;
            }
            _ => return None,
        }
    }
    Some((found, end))
}

/// Whether `read` (a packet of `body` bytes) is beyond the client's
/// negotiated Maximum Packet Size `cap` and carries the diagnostic property
/// `id` (or carries a malformed property section over the limit).
fn beyond_with(read: &Read1, at: usize, id: u8, cap: u32) -> bool {
    match read {
        Read1::Packet(_, body) => {
            let mut size = vec![0u8];
            varint(body.len(), &mut size);
            if size.len() + body.len() <= cap as usize {
                return false;
            }
            match diagnostics(body, at) {
                Some((found, _)) => found.contains(&id),
                None => true,
            }
        }
        Read1::Closed => false,
    }
}

/// Builds a well-formed 128-byte property list (two-byte Variable Byte Integer
/// Property Length `[0x80, 0x01]`) holding either a Reason String (`0x1f`) or a
/// User Property (`0x26`).
fn props_128(id: u8) -> Vec<u8> {
    let mut props = Vec::new();
    varint(128, &mut props);
    assert_eq!(props, [0x80, 0x01]);
    props.push(id);
    match id {
        0x1f => {
            bytes_field(&[b'r'; 125], &mut props);
        }
        0x26 => {
            bytes_field(b"k", &mut props);
            bytes_field(&[b'v'; 122], &mut props);
        }
        _ => unreachable!(),
    }
    assert_eq!(props.len(), 2 + 128);
    props
}

/// Guards that `beyond_with` and `diagnostics` decode multi-byte Property
/// Lengths (`[0x80, 0x01]` = 128 bytes) on PUBACK (0x00, 0x10, 0x97), PUBREC
/// (0x00, 0x10, 0x97), PUBREL, PUBCOMP (0x00 and 0x92), and UNSUBACK (0x00 and
/// 0x11).
fn guard_varint_diagnostics() {
    for (first, reason_before, reason_after, at) in [
        (0x40u8, Some(0x00u8), None, 3usize),
        (0x40, Some(0x10), None, 3),
        (0x40, Some(0x97), None, 3),
        (0x50, Some(0x00), None, 3),
        (0x50, Some(0x10), None, 3),
        (0x50, Some(0x97), None, 3),
        (0x62, Some(0x00), None, 3),
        (0x70, Some(0x00), None, 3),
        (0x70, Some(0x92), None, 3),
        (0xb0, None, Some(0x00u8), 2),
        (0xb0, None, Some(0x11), 2),
    ] {
        for (id, other) in [(0x1fu8, 0x26u8), (0x26, 0x1f)] {
            let mut body = vec![0x00, 0x05];
            if let Some(code) = reason_before {
                body.push(code);
            }
            body.extend_from_slice(&props_128(id));
            let expected_end = body.len();
            if let Some(code) = reason_after {
                body.push(code);
            }
            let parsed = diagnostics(&body, at);
            assert_eq!(
                parsed,
                Some((vec![id], expected_end)),
                "conformance-guard: varint-diagnostics-parse ({first:#04x}, {id:#04x})"
            );
            if let Some(code) = reason_after {
                assert_eq!(
                    &body[expected_end..],
                    &[code],
                    "conformance-guard: varint-unsuback-reason ({code:#04x})"
                );
            }
            let frame = Read1::Packet(first, body);
            assert!(
                beyond_with(&frame, at, id, CAP),
                "conformance-guard: varint-beyond-caught ({first:#04x}, {id:#04x})"
            );
            assert!(
                !beyond_with(&frame, at, other, CAP),
                "conformance-guard: varint-beyond-distinct ({first:#04x}, {id:#04x})"
            );
        }
    }
}

#[test]
fn pubrel_pubcomp_and_unsuback_stay_within_the_maximum_packet_size() {
    guard_varint_diagnostics();
    let broker = Broker::start();
    // Test at the smallest admitted cap (24) and across the exact size
    // boundaries of a User Property diagnostic (36 / 37) and a Reason String
    // diagnostic (38 / 39), for a subscriber whose messages are in memory, then
    // for one whose session is kept.
    let caps = [CAP, 36, 37, 38, 39];
    for (cap, kept) in (caps.map(|cap| (cap, false)).into_iter()).chain(caps.map(|cap| (cap, true)))
    {
        let sub_id = format!("small-sub-{cap}-{}", u8::from(kept));
        let pub_id = format!("small-pub-{cap}");
        let topic = format!("d/{cap}");
        let mut subscriber = if kept {
            let mut body = Vec::new();
            bytes_field(b"MQTT", &mut body);
            body.extend_from_slice(&[V5, 0x02, 0, 60, 10, 0x11, 0, 0, 1, 44, 0x27]);
            body.extend_from_slice(&cap.to_be_bytes());
            bytes_field(sub_id.as_bytes(), &mut body);
            let mut client = Client::open(&broker);
            client.send(&packet(0x10, &body));
            let read = client.read();
            assert!(
                matches!(&read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0),
                "conformance-guard: connected ({read:02x?})"
            );
            client
        } else {
            connected(&broker, V5, sub_id.as_bytes(), Some(cap))
        };
        let mut publisher = connected(&broker, V5, pub_id.as_bytes(), Some(cap));
        subscriber.send(&packet(
            0x82,
            &list_body(V5, 1, &[(topic.as_bytes(), Some(2))]),
        ));
        let suback = subscriber.read();
        assert_eq!(
            suback,
            Read1::Packet(0x90, vec![0, 1, 0, 2]),
            "conformance-guard: subscribed (cap {cap})"
        );
        // The publisher's QoS 2 exchange: PUBLISH, PUBREC, PUBREL, PUBCOMP.
        let mut publish = Vec::new();
        bytes_field(topic.as_bytes(), &mut publish);
        publish.extend_from_slice(&9u16.to_be_bytes());
        publish.push(0);
        publish.push(b'x');
        publisher.send(&packet(0x34, &publish));
        let pubrec = publisher.read();
        assert!(
            matches!(&pubrec, Read1::Packet(0x50, body) if body[..2] == [0, 9]),
            "conformance-guard: pubrec (cap {cap}: {pubrec:02x?})"
        );
        publisher.send(&[0x62, 2, 0, 9]);
        let pubcomp = publisher.read();
        assert!(
            matches!(&pubcomp, Read1::Packet(0x70, body) if body[..2] == [0, 9]),
            "conformance-guard: pubcomp (cap {cap}: {pubcomp:02x?})"
        );
        // A failing PUBCOMP too, where a broker would explain itself: a PUBREL
        // for an identifier that holds no exchange is answered 0x92.
        publisher.send(&[0x62, 2, 0, 0x77]);
        let refused = publisher.read();
        assert!(
            matches!(&refused, Read1::Packet(0x70, body) if body[..2] == [0, 0x77] && body.get(2) == Some(&0x92)),
            "conformance-guard: pubcomp-0x92 (cap {cap}: {refused:02x?})"
        );
        assert!(
            !beyond_with(&pubcomp, 3, 0x1f, cap) && !beyond_with(&refused, 3, 0x1f, cap),
            "conformance-assert: pubcomp-reason-string-within-limit (cap {cap}: {pubcomp:02x?}, {refused:02x?})"
        );
        assert!(
            !beyond_with(&pubcomp, 3, 0x26, cap) && !beyond_with(&refused, 3, 0x26, cap),
            "conformance-assert: pubcomp-user-property-within-limit (cap {cap}: {pubcomp:02x?}, {refused:02x?})"
        );
        // The subscriber's QoS 2 exchange: PUBLISH, PUBREC, PUBREL, PUBCOMP.
        let delivery = subscriber.read();
        let Read1::Packet(first, body) = &delivery else {
            panic!("conformance-guard: delivery (cap {cap}: {delivery:02x?})");
        };
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        assert!(
            first & 0xf6 == 0x34 && body.len() > 4 + topic_len,
            "conformance-guard: delivery (cap {cap}: {delivery:02x?})"
        );
        let id = [body[2 + topic_len], body[3 + topic_len]];
        subscriber.send(&[0x50, 2, id[0], id[1]]);
        let pubrel = subscriber.read();
        assert!(
            matches!(&pubrel, Read1::Packet(0x62, body) if body[..2] == id),
            "conformance-guard: pubrel (cap {cap}: {pubrel:02x?})"
        );
        let Read1::Packet(_, pubrel_body) = &pubrel else {
            unreachable!()
        };
        assert!(
            pubrel_body.len() == 2 || matches!(pubrel_body[2], 0x00 | 0x92),
            "conformance-assert: pubrel-reason-code (cap {cap}: {pubrel:02x?})"
        );
        assert!(
            !beyond_with(&pubrel, 3, 0x1f, cap),
            "conformance-assert: pubrel-reason-string-within-limit (cap {cap}: {pubrel:02x?})"
        );
        assert!(
            !beyond_with(&pubrel, 3, 0x26, cap),
            "conformance-assert: pubrel-user-property-within-limit (cap {cap}: {pubrel:02x?})"
        );
        subscriber.send(&[0x70, 2, id[0], id[1]]);
        subscriber.send(&packet(
            0xa2,
            &list_body(V5, 2, &[(topic.as_bytes(), None)]),
        ));
        let unsuback = subscriber.read();
        assert!(
            matches!(&unsuback, Read1::Packet(0xb0, body) if body.len() >= 2
                && body[..2] == [0, 2]
                && diagnostics(body, 2).is_some_and(|(_, end)| body[end..] == [0x00])),
            "conformance-guard: unsuback (cap {cap}: {unsuback:02x?})"
        );
        // An UNSUBACK that is not a plain success, where a broker would explain
        // itself: no subscription existed (0x11). This broker writes no UNSUBACK
        // failure code (0x80 or more) that a client can provoke.
        subscriber.send(&packet(0xa2, &list_body(V5, 3, &[(b"none/x", None)])));
        let none = subscriber.read();
        assert!(
            matches!(&none, Read1::Packet(0xb0, body) if body.len() >= 2
                && body[..2] == [0, 3]
                && diagnostics(body, 2).is_some_and(|(_, end)| body[end..] == [0x11])),
            "conformance-guard: unsuback-0x11 (cap {cap}: {none:02x?})"
        );
        assert!(
            !beyond_with(&unsuback, 2, 0x1f, cap) && !beyond_with(&none, 2, 0x1f, cap),
            "conformance-assert: unsuback-reason-string-within-limit (cap {cap}: {unsuback:02x?}, {none:02x?})"
        );
        assert!(
            !beyond_with(&unsuback, 2, 0x26, cap) && !beyond_with(&none, 2, 0x26, cap),
            "conformance-assert: unsuback-user-property-within-limit (cap {cap}: {unsuback:02x?}, {none:02x?})"
        );
        subscriber.send(&[0xe0, 0]);
        publisher.send(&[0xe0, 0]);
    }
}

#[test]
fn connack_suback_and_disconnect_stay_within_the_maximum_packet_size() {
    /// `beyond_with` for a CONNACK, whose list may open with properties of a
    /// fixed length: they are taken off the packet and off the limit.
    fn connack_beyond(read: &Read1, id: u8, cap: u32) -> bool {
        let Read1::Packet(first, body) = read else {
            return false;
        };
        let mut at = 3;
        while let Some(length) = body.get(at).and_then(|property| match property {
            0x24 | 0x25 | 0x28 | 0x29 | 0x2a => Some(2),
            0x13 | 0x21 | 0x22 => Some(3),
            0x11 | 0x27 => Some(5),
            _ => None,
        }) {
            at += length;
        }
        let taken = u8::try_from(at - 3).unwrap();
        let mut rest = vec![body[0], body[1], body[2] - taken];
        rest.extend_from_slice(&body[at..]);
        beyond_with(&Read1::Packet(*first, rest), 2, id, cap - u32::from(taken))
    }

    /// A CONNECT of a client whose Maximum Packet Size is `cap`, followed by
    /// `more` properties.
    fn connect(client_id: &str, cap: u32, more: &[u8]) -> Vec<u8> {
        let mut body = b"\0\x04MQTT\x05\x02\0\x3c".to_vec();
        body.push(5 + u8::try_from(more.len()).unwrap());
        body.push(0x27);
        body.extend_from_slice(&cap.to_be_bytes());
        body.extend_from_slice(more);
        bytes_field(client_id.as_bytes(), &mut body);
        packet(0x10, &body)
    }

    let broker = Broker::start();
    let many: Vec<_> = (0..19).map(|i| format!("n/{i:02}")).collect();
    let many: Vec<_> = many.iter().map(|f| (f.as_bytes(), Some(0))).collect();
    // The smallest limit that admits this broker's CONNACK (24), and both
    // sides of the size at which a User Property of 31 bytes, then a Reason
    // String of 33, fits: beside a DISCONNECT of 4 bytes (35, 37), a refusing
    // CONNACK of 5 (36, 38), a SUBACK of one filter (37, 39), a CONNACK that
    // accepts and a SUBACK of nineteen filters, of 24 (55, 57).
    for cap in [CAP, 34, 35, 36, 37, 38, 39, 54, 55, 56, 57] {
        let mut client = Client::open(&broker);
        client.send(&connect(&format!("open-{cap}"), cap, &[]));
        let accepted = client.read();
        assert!(
            matches!(&accepted, Read1::Packet(0x20, body) if body.len() > 2
                && body[1] == 0
                && usize::from(body[2]) == body.len() - 3),
            "conformance-guard: connack-accepted (cap {cap}: {accepted:02x?})"
        );
        // Where a broker would explain itself: an Authentication Method that
        // is not supported (0x8c).
        let mut refused = Client::open(&broker);
        refused.send(&connect(&format!("refused-{cap}"), cap, b"\x15\0\x04none"));
        let refusal = refused.read();
        assert!(
            matches!(&refusal, Read1::Packet(0x20, body) if body.len() > 2
                && body[1] == 0x8c
                && usize::from(body[2]) == body.len() - 3),
            "conformance-guard: connack-refused-0x8c (cap {cap}: {refusal:02x?})"
        );
        assert!(
            !connack_beyond(&accepted, 0x1f, cap) && !connack_beyond(&refusal, 0x1f, cap),
            "conformance-assert: connack-reason-string-within-limit (cap {cap}: {accepted:02x?}, {refusal:02x?})"
        );
        assert!(
            !connack_beyond(&accepted, 0x26, cap) && !connack_beyond(&refusal, 0x26, cap),
            "conformance-assert: connack-user-property-within-limit (cap {cap}: {accepted:02x?}, {refusal:02x?})"
        );
        // One filter, nineteen, and one that is longer than the broker takes.
        let long = [b'f'; 1025];
        let mut granted = Vec::new();
        for (packet_id, filters, codes) in [
            (5u16, &[(&b"d/one"[..], Some(1))][..], vec![1]),
            (6, &many[..], vec![0; 19]),
            (9, &[(&long[..], Some(0))][..], vec![0x97]),
        ] {
            client.send(&packet(0x82, &list_body(V5, packet_id, filters)));
            let suback = client.read();
            assert!(
                matches!(&suback, Read1::Packet(0x90, body) if body.len() >= 2
                    && body[..2] == packet_id.to_be_bytes()
                    && diagnostics(body, 2).is_some_and(|(_, end)| body[end..] == codes)),
                "conformance-guard: suback-codes (cap {cap}: {suback:02x?})"
            );
            granted.push(suback);
        }
        assert!(
            !granted
                .iter()
                .any(|suback| beyond_with(suback, 2, 0x1f, cap)),
            "conformance-assert: suback-reason-string-within-limit (cap {cap}: {granted:02x?})"
        );
        assert!(
            !granted
                .iter()
                .any(|suback| beyond_with(suback, 2, 0x26, cap)),
            "conformance-assert: suback-user-property-within-limit (cap {cap}: {granted:02x?})"
        );
        // The two that refuse a packet: a PINGREQ with reserved flags (0x81,
        // by the framing), and reserved option bits in a SUBSCRIBE (0x82 or
        // 0x81, by the decoder).
        let mut other = connected(&broker, V5, format!("other-{cap}").as_bytes(), Some(cap));
        client.send(&[0xc1, 0]);
        other.send(b"\x82\x07\0\x09\0\0\x01t\xc0");
        let ended = [client.read(), other.read()];
        for disconnect in &ended {
            assert!(
                matches!(disconnect, Read1::Packet(0xe0, body)
                    if matches!(body.first(), Some(0x81 | 0x82))),
                "conformance-guard: disconnect-refuses (cap {cap}: {disconnect:02x?})"
            );
        }
        assert!(
            !ended.iter().any(|end| beyond_with(end, 1, 0x1f, cap)),
            "conformance-assert: disconnect-reason-string-within-limit (cap {cap}: {ended:02x?})"
        );
        assert!(
            !ended.iter().any(|end| beyond_with(end, 1, 0x26, cap)),
            "conformance-assert: disconnect-user-property-within-limit (cap {cap}: {ended:02x?})"
        );
    }
}

fn publish_v5(topic: &[u8], qos: u8, retain: bool, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(topic.len() + payload.len() + 6);
    bytes_field(topic, &mut body);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.push(0);
    body.extend_from_slice(payload);
    packet(0x30 | (qos << 1) | u8::from(retain), &body)
}

#[test]
fn puback_and_pubrec_stay_within_the_maximum_packet_size() {
    guard_varint_diagnostics();
    // The retained messages may take 2 MiB, four ninths of the limit: two of
    // 1_030_000 bytes, counted 1_031_280 each, leave no room for one of
    // 40_000, which is refused 0x97 (Quota exceeded).
    let broker = Broker::start_with(&["--stored-messages-limit", "4608K"]);
    let mut filler = connected(&broker, V5, b"puback-filler", None);
    let chunk = vec![b'r'; 1_030_000];
    for i in 0u16..2 {
        let topic = format!("r/{i:02}");
        let pid = i + 1;
        filler.send(&publish_v5(topic.as_bytes(), 1, true, pid, &chunk));
        let ack = filler.read();
        assert!(
            matches!(&ack, Read1::Packet(0x40, body) if body.len() >= 2
                && body[..2] == pid.to_be_bytes()
                && (body.len() == 2 || body[2] < 0x80)),
            "conformance-guard: fill-retained-{i} ({ack:02x?})"
        );
    }
    filler.send(&[0xe0, 0]);
    let overflow = vec![b'x'; 40_000];
    // Test at the smallest admitted cap (24) and across the exact size
    // boundaries of a User Property diagnostic (36 / 37) and a Reason String
    // diagnostic (38 / 39), on both accepted and refused (0x97) PUBACK/PUBREC.
    for cap in [CAP, 36, 37, 38, 39] {
        let cid = format!("ack-cap-{cap}");
        let mut client = connected(&broker, V5, cid.as_bytes(), Some(cap));
        let ok1 = format!("ok1/{cap}");
        client.send(&publish_v5(ok1.as_bytes(), 1, false, 1, b"a"));
        let puback_ok = client.read();
        assert!(
            matches!(&puback_ok, Read1::Packet(0x40, body) if body.len() >= 2
                && body[..2] == [0, 1]
                && (body.len() == 2 || matches!(body[2], 0x00 | 0x10))),
            "conformance-guard: puback-accepted (cap {cap}: {puback_ok:02x?})"
        );
        let over1 = format!("over1/{cap}");
        client.send(&publish_v5(over1.as_bytes(), 1, true, 2, &overflow));
        let puback_refused = client.read();
        assert!(
            matches!(&puback_refused, Read1::Packet(0x40, body) if body.len() >= 3
                && body[..2] == [0, 2]
                && body[2] == 0x97),
            "conformance-guard: puback-refused-0x97 (cap {cap}: {puback_refused:02x?})"
        );
        assert!(
            !beyond_with(&puback_ok, 3, 0x1f, cap) && !beyond_with(&puback_refused, 3, 0x1f, cap),
            "conformance-assert: puback-reason-string-within-limit (cap {cap}: ok={puback_ok:02x?}, refused={puback_refused:02x?})"
        );
        assert!(
            !beyond_with(&puback_ok, 3, 0x26, cap) && !beyond_with(&puback_refused, 3, 0x26, cap),
            "conformance-assert: puback-user-property-within-limit (cap {cap}: ok={puback_ok:02x?}, refused={puback_refused:02x?})"
        );
        let ok2 = format!("ok2/{cap}");
        client.send(&publish_v5(ok2.as_bytes(), 2, false, 3, b"b"));
        let pubrec_ok = client.read();
        assert!(
            matches!(&pubrec_ok, Read1::Packet(0x50, body) if body.len() >= 2
                && body[..2] == [0, 3]
                && (body.len() == 2 || matches!(body[2], 0x00 | 0x10))),
            "conformance-guard: pubrec-accepted (cap {cap}: {pubrec_ok:02x?})"
        );
        client.send(&[0x62, 2, 0, 3]);
        let pubcomp = client.read();
        assert!(
            matches!(&pubcomp, Read1::Packet(0x70, body) if body.len() >= 2 && body[..2] == [0, 3]),
            "conformance-guard: pubcomp-accepted (cap {cap}: {pubcomp:02x?})"
        );
        let over2 = format!("over2/{cap}");
        client.send(&publish_v5(over2.as_bytes(), 2, true, 4, &overflow));
        let pubrec_refused = client.read();
        assert!(
            matches!(&pubrec_refused, Read1::Packet(0x50, body) if body.len() >= 3
                && body[..2] == [0, 4]
                && body[2] == 0x97),
            "conformance-guard: pubrec-refused-0x97 (cap {cap}: {pubrec_refused:02x?})"
        );
        assert!(
            !beyond_with(&pubrec_ok, 3, 0x1f, cap) && !beyond_with(&pubrec_refused, 3, 0x1f, cap),
            "conformance-assert: pubrec-reason-string-within-limit (cap {cap}: ok={pubrec_ok:02x?}, refused={pubrec_refused:02x?})"
        );
        assert!(
            !beyond_with(&pubrec_ok, 3, 0x26, cap) && !beyond_with(&pubrec_refused, 3, 0x26, cap),
            "conformance-assert: pubrec-user-property-within-limit (cap {cap}: ok={pubrec_ok:02x?}, refused={pubrec_refused:02x?})"
        );
        client.send(&[0xe0, 0]);
    }
}

/// A PUBREL with the reason 0x92 (Packet Identifier not found) is one a
/// client may send (MQTT 5 table 3-6), and every PUBREL is answered by a
/// PUBCOMP (MQTT-4.3.3-11). It ends the exchange as any PUBREL does: the
/// message stays delivered once, and the identifier is free for a new one.
#[test]
fn a_pubrel_with_reason_0x92_ends_its_exchange_and_the_connection_stays() {
    let broker = Broker::start();
    let mut reader = connected(&broker, V5, b"reader", None);
    reader.send(&packet(0x82, &list_body(V5, 1, &[(b"r/92", Some(0))])));
    assert!(matches!(reader.read(), Read1::Packet(0x90, _)));
    let mut client = connected(&broker, V5, b"device", None);
    let release = packet(0x62, &[0, 7, 0x92]);
    for payload in [b"first", b"again"] {
        client.send(&publish_v5(b"r/92", 2, false, 7, payload));
        assert_eq!(client.read(), Read1::Packet(0x50, vec![0, 7]));
        client.send(&release);
        assert_eq!(client.read(), Read1::Packet(0x70, vec![0, 7]));
        let Read1::Packet(0x30, delivered) = reader.read() else {
            panic!("the message is delivered")
        };
        assert!(delivered.ends_with(payload), "{delivered:02x?}");
    }
    // Nobody knows the identifier any more: the answer says so.
    client.send(&release);
    assert_eq!(client.read(), Read1::Packet(0x70, vec![0, 7, 0x92]));
    client.send(&packet(0xc0, &[]));
    assert_eq!(client.read(), Read1::Packet(0xd0, vec![]));
}

/// A SUBSCRIBE and an UNSUBSCRIBE that carry the identifier of a QoS 2
/// exchange still open, as a device sends them that restarted and counts from
/// 1 again: the rule on identifiers binds the client alone (MQTT-2.2.1-3,
/// MQTT-2.3.1-2 in 3.1.1), and each packet has its own answer. The exchange
/// goes on beside them: the same PUBLISH again is not delivered twice, and its
/// PUBREL ends it.
#[test]
fn a_request_with_the_identifier_of_an_open_exchange_is_served() {
    for level in [V5, V311] {
        let broker = Broker::start();
        let mut client = connected(&broker, level, b"restarted", None);
        client.send(&packet(0x82, &list_body(level, 9, &[(b"q/2", Some(0))])));
        assert_eq!(identifier(&client.read()), Some(9), "level {level}");
        let mut publish = b"\0\x03q/2\0\x01".to_vec();
        if level == V5 {
            publish.push(0);
        }
        publish.extend_from_slice(b"once");
        client.send(&packet(0x34, &publish));
        let mut seen = [client.read(), client.read()];
        seen.sort_by_key(|read| matches!(read, Read1::Packet(0x50, _)));
        assert!(
            matches!(&seen, [Read1::Packet(0x30, _), Read1::Packet(0x50, body)] if body == &[0, 1]),
            "level {level}: {seen:02x?}"
        );

        client.send(&packet(0x82, &list_body(level, 1, &[(b"other", Some(0))])));
        let suback = client.read();
        assert!(
            matches!(suback, Read1::Packet(0x90, _)) && identifier(&suback) == Some(1),
            "level {level}: {suback:02x?}"
        );
        client.send(&packet(0xa2, &list_body(level, 1, &[(b"other", None)])));
        let unsuback = client.read();
        assert!(
            matches!(unsuback, Read1::Packet(0xb0, _)) && identifier(&unsuback) == Some(1),
            "level {level}: {unsuback:02x?}"
        );

        // DUP: the same message again.
        client.send(&packet(0x3c, &publish));
        assert_eq!(client.read(), Read1::Packet(0x50, vec![0, 1]));
        client.send(&packet(0x62, &[0, 1]));
        assert_eq!(client.read(), Read1::Packet(0x70, vec![0, 1]));
        client.send(&packet(0xc0, &[]));
        assert_eq!(client.read(), Read1::Packet(0xd0, vec![]));
    }
}

/// A client that reads loses no message of a subscription that it has while it
/// subscribes to something else, whether that takes one request of the core or
/// several.
#[test]
fn a_client_that_subscribes_loses_no_message_of_its_other_subscriptions() {
    const TOGETHER: usize = 20;
    let live = |n: usize| [&b"\0\x04live\0"[..], format!("{n:06}").as_bytes()].concat();
    {
        let broker = Broker::start_with(&[]);
        let mut publisher = connected(&broker, V5, b"publisher", None);
        let mut subscribes = connected(&broker, V5, b"subscribes", None);
        let mut beside = connected(&broker, V5, b"beside", None);
        for reader in [&mut subscribes, &mut beside] {
            reader.send(&packet(0x82, &list_body(V5, 1, &[(b"live", Some(0))])));
            assert_eq!(reader.read(), Read1::Packet(0x90, vec![0, 1, 0, 0]));
        }
        for turn in 0..100 {
            let wanted = turn * TOGETHER..(turn + 1) * TOGETHER;
            let topics: Vec<_> = (0..[1, 9][turn % 2])
                .map(|i| format!("else/{turn}/{i}"))
                .collect();
            let filters: Vec<_> = topics.iter().map(|t| (t.as_bytes(), Some(0))).collect();
            let sent: Vec<_> = wanted
                .clone()
                .flat_map(|n| packet(0x30, &live(n)))
                .collect();
            publisher.send(&sent);
            subscribes.send(&packet(0x82, &list_body(V5, 2, &filters)));
            let mut read = Vec::new();
            for _ in 0..=TOGETHER {
                match subscribes.read() {
                    Read1::Packet(0x90, _) => {}
                    Read1::Packet(0x30, body) => read.push(body),
                    other => panic!(
                        "SUBSCRIBE {turn}: {other:02x?} after {} of {TOGETHER}",
                        read.len()
                    ),
                }
            }
            assert_eq!(read, wanted.clone().map(live).collect::<Vec<_>>());
            for n in wanted {
                assert_eq!(beside.read(), Read1::Packet(0x30, live(n)));
            }
        }
    }
}

/// A client reads the SUBACK of its SUBSCRIBE before the messages of its
/// filters, those kept for it and those published meanwhile. MQTT lets a broker
/// send them first (3.8.4): this one does not, however many the filters are and
/// however many requests of the core they take. From the first message published
/// meanwhile that it is sent, it has them all.
#[test]
fn the_suback_comes_before_the_messages_of_its_filters_however_many_they_are() {
    {
        let broker = Broker::start_with(&[]);
        let mut publisher = connected(&broker, V5, b"publisher", None);
        for qos in 1..3 {
            let topic = [b"kept/", &[b'0' + qos][..]].concat();
            publisher.send(&publish_v5(&topic, qos, true, qos.into(), b"kept"));
            assert!(matches!(publisher.read(), Read1::Packet(0x40 | 0x50, _)));
        }
        publisher.send(&packet(0x31, b"\0\x06kept/0\0kept"));
        for count in [8, 9, 80] {
            let mut reader = connected(&broker, V5, format!("reader-{count}").as_bytes(), None);
            let others: Vec<_> = (4..count).map(|i| format!("other/{i}")).collect();
            let mut filters = vec![
                (&b"kept/0"[..], Some(2)),
                (b"kept/1", Some(2)),
                (b"kept/2", Some(2)),
                (b"live", Some(2)),
            ];
            filters.extend(others.iter().map(|other| (other.as_bytes(), Some(0))));
            reader.send(&packet(0x82, &list_body(V5, 1, &filters)));
            for n in 0..100 {
                publisher.send(&packet(0x30, &[b"\0\x04live\0", &[n][..]].concat()));
            }
            let first = reader.read();
            assert!(
                matches!(&first, Read1::Packet(0x90, body) if body.len() == 3 + count),
                "{count} filters: {first:02x?}"
            );
            // All of the others may have come before the SUBSCRIBE was taken.
            publisher.send(&packet(0x30, b"\0\x04live\0\x64"));
            let (mut kept, mut last) = (0, None);
            while kept < 3 || last != Some(100) {
                let Read1::Packet(first, body) = reader.read() else {
                    panic!("{count} filters: closed after {kept} kept")
                };
                assert_eq!(first >> 4, 3, "{body:02x?}");
                if body.ends_with(b"kept") {
                    kept += 1;
                } else {
                    let n = *body.last().expect("a number");
                    assert_eq!(last.map_or(n, |before| before + 1), n, "{count} filters");
                    last = Some(n);
                }
            }
        }
    }
}

/// A client that subscribes to more goes on receiving what it had: the messages
/// that wait for the SUBACK come after it, all of them and in their order.
#[test]
fn a_client_that_subscribes_to_more_loses_no_message() {
    {
        let broker = Broker::start_with(&[]);
        let mut publisher = connected(&broker, V5, b"publisher", None);
        let mut reader = connected(&broker, V5, b"reader", None);
        reader.send(&packet(0x82, &list_body(V5, 1, &[(b"live", Some(0))])));
        assert!(matches!(reader.read(), Read1::Packet(0x90, _)));
        let others: Vec<_> = (0..200).map(|i| format!("other/{i}")).collect();
        let filters: Vec<_> = (others.iter().map(|other| (other.as_bytes(), Some(0)))).collect();
        let mut expected = 0u8;
        for id in 2..5 {
            reader.send(&packet(0x82, &list_body(V5, id, &filters)));
            for _ in 0..60 {
                publisher.send(&packet(0x30, &[b"\0\x04live\0", &[expected][..]].concat()));
                expected += 1;
            }
        }
        let mut next = 0;
        while next < expected {
            match reader.read() {
                Read1::Packet(0x90, body) => assert_eq!(body.len(), 3 + 200),
                Read1::Packet(0x30, body) => {
                    assert_eq!(body.last(), Some(&next));
                    next += 1;
                }
                other => panic!("before {next}: {other:02x?}"),
            }
        }
    }
}

/// The answer to forty filters is longer than a client takes that announces a
/// Maximum Packet Size of 32. Its length is known at once: the connection is
/// closed before the store keeps or forgets any of the filters.
#[test]
fn a_request_whose_answer_the_client_cannot_take_changes_nothing() {
    let broker = Broker::start();
    let mut publisher = connected(&broker, V5, b"publisher", None);
    // Each return to the session: its state, and what a message on `first` meets.
    let open = |present: u8| {
        let mut client = Client::open(&broker);
        // Clean Start off, a session that never expires, 32 bytes at most.
        client.send(&packet(
            0x10,
            b"\0\x04MQTT\x05\0\0\x3c\x0a\x11\xff\xff\xff\xff\x27\0\0\0\x20\0\x06device",
        ));
        let accepted = client.read();
        assert!(
            matches!(&accepted, Read1::Packet(0x20, body) if body[..2] == [present, 0]),
            "{accepted:02x?}"
        );
        client
    };
    let filters: Vec<_> = (0..40).map(|i| format!("many/{i:02}")).collect();
    let list = |options: Option<u8>| {
        let filters: Vec<_> = filters.iter().map(|f| (f.as_bytes(), options)).collect();
        list_body(V5, 9, &filters)
    };
    let mut reaches = |reason: &[u8]| {
        publisher.send(&publish_v5(b"many/00", 1, false, 5, b"x"));
        let answer = publisher.read();
        assert_eq!(answer, Read1::Packet(0x40, [&[0, 5], reason].concat()));
    };

    let mut client = open(0);
    client.send(&packet(0x82, &list(Some(1))));
    assert_eq!(client.read(), Read1::Closed);
    reaches(&[0x10]);

    let mut client = open(1);
    client.send(&packet(0x82, &list_body(V5, 1, &[(b"many/00", Some(1))])));
    assert_eq!(client.read(), Read1::Packet(0x90, vec![0, 1, 0, 1]));
    client.send(&packet(0xa2, &list(None)));
    assert_eq!(client.read(), Read1::Closed);
    reaches(&[]);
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
