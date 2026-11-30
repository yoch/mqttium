//! Acknowledgements the broker writes, read on the wire (slice 5 of lot
//! 13), at level 5 and at level 4: the Packet Identifier of a SUBACK and an
//! UNSUBACK, the order of UNSUBACK Reason Codes, the Reason Code of a
//! PUBREL, and the diagnostic properties of a PUBREL, a PUBCOMP and an
//! UNSUBACK under the client's Maximum Packet Size.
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
    client.send(&packet(0x82, &list_body(V5, 1, &[(b"o/1", Some(1))])));
    let suback = client.read();
    assert_eq!(
        suback,
        Read1::Packet(0x90, vec![0, 1, 0, 1]),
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
}

/// The properties of a received MQTT 5 acknowledgement, from `at` in its
/// body: a Property Length then properties. Only the two diagnostic kinds
/// are told apart; an unknown property ends the scan.
fn diagnostics(body: &[u8], at: usize) -> Vec<u8> {
    let mut found = Vec::new();
    let Some(&length) = body.get(at) else {
        return found;
    };
    let end = (at + 1 + usize::from(length & 0x7f)).min(body.len());
    let mut i = at + 1;
    let string = |i: usize| -> Option<usize> {
        let n = usize::from(u16::from_be_bytes([*body.get(i)?, *body.get(i + 1)?]));
        Some(i + 2 + n)
    };
    while i < end {
        match body[i] {
            0x1f => {
                found.push(0x1f);
                let Some(next) = string(i + 1) else { break };
                i = next;
            }
            0x26 => {
                found.push(0x26);
                let Some(next) = string(i + 1).and_then(string) else {
                    break;
                };
                i = next;
            }
            _ => break,
        }
    }
    found
}

/// Whether `read` (a packet of `body` bytes) is beyond the client's
/// Maximum Packet Size and carries the diagnostic property `id`.
fn beyond_with(read: &Read1, at: usize, id: u8) -> bool {
    match read {
        Read1::Packet(_, body) => {
            let mut size = vec![0u8];
            varint(body.len(), &mut size);
            size.len() + body.len() > CAP as usize && diagnostics(body, at).contains(&id)
        }
        Read1::Closed => false,
    }
}

#[test]
fn pubrel_pubcomp_and_unsuback_stay_within_the_maximum_packet_size() {
    let broker = Broker::start();
    let mut subscriber = connected(&broker, V5, b"small-sub", Some(CAP));
    let mut publisher = connected(&broker, V5, b"small-pub", Some(CAP));
    subscriber.send(&packet(0x82, &list_body(V5, 1, &[(b"d/t", Some(2))])));
    let suback = subscriber.read();
    assert_eq!(
        suback,
        Read1::Packet(0x90, vec![0, 1, 0, 2]),
        "conformance-guard: subscribed"
    );
    // The publisher's QoS 2 exchange: PUBLISH, PUBREC, PUBREL, PUBCOMP.
    let mut publish = Vec::new();
    bytes_field(b"d/t", &mut publish);
    publish.extend_from_slice(&9u16.to_be_bytes());
    publish.push(0);
    publish.push(b'x');
    publisher.send(&packet(0x34, &publish));
    let pubrec = publisher.read();
    assert!(
        matches!(&pubrec, Read1::Packet(0x50, body) if body[..2] == [0, 9]),
        "conformance-guard: pubrec ({pubrec:02x?})"
    );
    publisher.send(&[0x62, 2, 0, 9]);
    let pubcomp = publisher.read();
    assert!(
        matches!(&pubcomp, Read1::Packet(0x70, body) if body[..2] == [0, 9]),
        "conformance-guard: pubcomp ({pubcomp:02x?})"
    );
    // A failing PUBCOMP too, where a broker would explain itself: a PUBREL
    // for an identifier that holds no exchange is answered 0x92.
    publisher.send(&[0x62, 2, 0, 0x77]);
    let refused = publisher.read();
    assert!(
        matches!(&refused, Read1::Packet(0x70, body) if body[..2] == [0, 0x77] && body.get(2) == Some(&0x92)),
        "conformance-guard: pubcomp-0x92 ({refused:02x?})"
    );
    assert!(
        !beyond_with(&pubcomp, 3, 0x1f) && !beyond_with(&refused, 3, 0x1f),
        "conformance-assert: pubcomp-reason-string-within-limit ({pubcomp:02x?}, {refused:02x?})"
    );
    assert!(
        !beyond_with(&pubcomp, 3, 0x26) && !beyond_with(&refused, 3, 0x26),
        "conformance-assert: pubcomp-user-property-within-limit ({pubcomp:02x?}, {refused:02x?})"
    );
    // The subscriber's QoS 2 exchange: PUBLISH, PUBREC, PUBREL, PUBCOMP.
    let delivery = subscriber.read();
    let Read1::Packet(first, body) = &delivery else {
        panic!("conformance-guard: delivery ({delivery:02x?})");
    };
    assert!(
        first & 0xf6 == 0x34 && body.len() > 7,
        "conformance-guard: delivery ({delivery:02x?})"
    );
    let id = [body[5], body[6]];
    subscriber.send(&[0x50, 2, id[0], id[1]]);
    let pubrel = subscriber.read();
    assert!(
        matches!(&pubrel, Read1::Packet(0x62, body) if body[..2] == id),
        "conformance-guard: pubrel ({pubrel:02x?})"
    );
    let Read1::Packet(_, pubrel_body) = &pubrel else {
        unreachable!()
    };
    assert!(
        pubrel_body.len() == 2 || matches!(pubrel_body[2], 0x00 | 0x92),
        "conformance-assert: pubrel-reason-code ({pubrel:02x?})"
    );
    assert!(
        !beyond_with(&pubrel, 3, 0x1f),
        "conformance-assert: pubrel-reason-string-within-limit ({pubrel:02x?})"
    );
    assert!(
        !beyond_with(&pubrel, 3, 0x26),
        "conformance-assert: pubrel-user-property-within-limit ({pubrel:02x?})"
    );
    subscriber.send(&[0x70, 2, id[0], id[1]]);
    subscriber.send(&packet(0xa2, &list_body(V5, 2, &[(b"d/t", None)])));
    let unsuback = subscriber.read();
    assert!(
        matches!(&unsuback, Read1::Packet(0xb0, body) if body[..2] == [0, 2]),
        "conformance-guard: unsuback ({unsuback:02x?})"
    );
    // An UNSUBACK that is not a plain success, where a broker would explain
    // itself: no subscription existed (0x11). This broker writes no UNSUBACK
    // failure code (0x80 or more) that a client can provoke.
    subscriber.send(&packet(0xa2, &list_body(V5, 3, &[(b"none/x", None)])));
    let none = subscriber.read();
    assert!(
        matches!(&none, Read1::Packet(0xb0, body) if body[..2] == [0, 3] && body.last() == Some(&0x11)),
        "conformance-guard: unsuback-0x11 ({none:02x?})"
    );
    assert!(
        !beyond_with(&unsuback, 2, 0x1f) && !beyond_with(&none, 2, 0x1f),
        "conformance-assert: unsuback-reason-string-within-limit ({unsuback:02x?}, {none:02x?})"
    );
    assert!(
        !beyond_with(&unsuback, 2, 0x26) && !beyond_with(&none, 2, 0x26),
        "conformance-assert: unsuback-user-property-within-limit ({unsuback:02x?}, {none:02x?})"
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
