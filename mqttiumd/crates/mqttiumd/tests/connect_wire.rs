//! CONNECT validation and refusal read on the wire (slice 4 of lot 13), at
//! level 5 and at level 4: what the broker answers to a CONNECT it must
//! refuse or accept, and whether it then closes.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witnesses of
//! the conformance gate: a message `conformance-guard: <name>` names what
//! must hold before a claim is graded, `conformance-assert: <name>` the
//! claim's own observation. A close is observed passively: after a refusal
//! the client sends nothing more and reads end of stream or a reset within
//! 1.5 s, before the broker's CONNECT deadline could close it; a packet, or
//! silence until then, leaves the connection open. (A
//! second packet from the client could itself cause the close, so it would
//! not show that the refused CONNECT did.)
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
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
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-connect-wire-{}-{}",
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
    /// Neither a packet nor a close within a bounded wait.
    Silent,
}

struct Client {
    stream: TcpStream,
    /// Taken before the TCP connect: the start of the refusal budget.
    started: Instant,
}

impl Client {
    fn open(broker: &Broker) -> Self {
        Self::open_at(broker.addr)
    }

    fn open_at(addr: SocketAddr) -> Self {
        let started = Instant::now();
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Self { stream, started }
    }

    /// The instant by which a refusal and the close after it must both
    /// have been read: `REFUSAL_BUDGET` after the connection's start, well
    /// before the broker's CONNECT deadline (3 s), which closes an
    /// unconnected peer whatever its refusal did.
    fn deadline(&self) -> Instant {
        self.started + REFUSAL_BUDGET
    }

    /// One packet, a close (end of stream or a reset), or `Silent` when
    /// neither has begun before `deadline`. An interrupted read is retried;
    /// a timed-out read is never a close.
    fn read_until(&mut self, deadline: Instant) -> Read1 {
        let mut first = [0u8; 1];
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Read1::Silent;
            }
            self.stream.set_read_timeout(Some(left)).unwrap();
            let read = self.stream.read(&mut first);
            self.stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            match read {
                Ok(0) => return Read1::Closed,
                Ok(_) => return self.read_rest(first[0]),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    return Read1::Silent;
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                            | ErrorKind::BrokenPipe
                    ) =>
                {
                    return Read1::Closed;
                }
                Err(e) => panic!("conformance-guard: read-decided ({e})"),
            }
        }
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

    /// Whether the broker closes the connection within `limit`, observed
    /// passively: end of stream or a reset. A packet, or silence until
    /// `limit`, leaves it open.
    fn closed_within(&mut self, limit: Duration) -> bool {
        self.read_until(Instant::now() + limit) == Read1::Closed
    }

    fn read(&mut self) -> Read1 {
        let mut first = [0u8; 1];
        if self.read_exact(&mut first).is_err() {
            return Read1::Closed;
        }
        self.read_rest(first[0])
    }

    fn read_rest(&mut self, first: u8) -> Read1 {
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
        Read1::Packet(first, body)
    }
}

/// A success CONNACK at `level`: return code / reason 0.
fn is_success(read: &Read1) -> bool {
    matches!(read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0)
}

/// The time from before the TCP connect within which a refused CONNECT
/// must have been answered and the connection closed: half the broker's
/// CONNECT deadline (3 s), which closes an unconnected peer whatever its
/// refusal did, so that only a refusal-driven close can meet it.
const REFUSAL_BUDGET: Duration = Duration::from_millis(1500);

/// A CONNECT the broker must refuse: the first read (`Silent` when nothing
/// came within the budget), and whether the connection was then closed
/// within the same budget, measured from before the TCP connect and
/// observed passively (nothing more is sent).
fn refused_and_closed(broker: &Broker, connect: &[u8]) -> (Read1, bool) {
    let mut client = Client::open(broker);
    client.send(connect);
    let deadline = client.deadline();
    let first = client.read_until(deadline);
    let closed = match first {
        Read1::Closed => true,
        Read1::Silent => false,
        Read1::Packet(..) => client.read_until(deadline) == Read1::Closed,
    };
    (first, closed)
}

// -- MQTT 5.0 -----------------------------------------------------------

#[test]
fn an_unsupported_protocol_level_is_refused_then_closed() {
    let broker = Broker::start();
    // A level-6 CONNECT laid out as level 5.
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(6, 0x02, b"level-six", &[0])),
    );
    // The broker MAY answer with CONNACK 0x84 before the close it MUST
    // make. A broker that also serves MQTT 3.1.1 may instead give the
    // answer MQTT 3.1.1 MQTT-3.1.2-2 requires of it for a level it does not
    // support, the two-byte CONNACK of return code 0x01: the level-6 client
    // is of neither version. Any other answer is not this refusal.
    assert!(
        first == Read1::Closed
            || first == Read1::Packet(0x20, vec![0, 1])
            || matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x84),
        "conformance-guard: unsupported-level-refusal ({first:02x?})"
    );
    assert!(
        closed,
        "conformance-assert: unsupported-level-closed (after {first:02x?}, the connection stayed open)"
    );
}

/// A level-5 client, connected.
fn connected_v5(broker: &Broker, client_id: &[u8]) -> Client {
    let mut client = Client::open(broker);
    client.send(&packet(0x10, &connect_body(V5, 0x02, client_id, &[])));
    let first = client.read();
    assert!(
        is_success(&first),
        "conformance-guard: connected ({first:02x?})"
    );
    client
}

/// A ClientID, a Topic Name or Filter and a Will Topic are each checked
/// again below the codec, so the string here is one the broker reads and
/// keeps nothing of: a User Property of a SUBSCRIBE, which an open
/// connection answers by a SUBACK.
#[test]
fn a_surrogate_in_a_received_string_is_refused() {
    let broker = Broker::start();
    let mut client = connected_v5(&broker, b"surrogate");
    let mut properties = vec![0x26];
    bytes_field(b"k", &mut properties);
    bytes_field(b"a\xed\xa0\x80b", &mut properties);
    let mut body = 7u16.to_be_bytes().to_vec();
    varint(properties.len(), &mut body);
    body.extend_from_slice(&properties);
    bytes_field(b"s/t", &mut body);
    body.push(1);
    client.send(&packet(0x82, &body));
    let first = client.read();
    let refused = match &first {
        Read1::Closed => true,
        Read1::Packet(0xe0, body) => body.first().is_some_and(|&reason| reason >= 0x80),
        Read1::Packet(..) | Read1::Silent => false,
    };
    assert!(
        refused,
        "conformance-assert: surrogate-refused (U+D800 in a User Property: {first:02x?})"
    );
}

#[test]
fn a_nul_in_a_received_string_is_refused() {
    let broker = Broker::start();
    let mut client = connected_v5(&broker, b"nul");
    let mut properties = vec![0x26];
    bytes_field(b"k", &mut properties);
    bytes_field(b"a\x00b", &mut properties);
    let mut body = 7u16.to_be_bytes().to_vec();
    varint(properties.len(), &mut body);
    body.extend_from_slice(&properties);
    bytes_field(b"s/t", &mut body);
    body.push(1);
    client.send(&packet(0x82, &body));
    let first = client.read();
    let refused = match &first {
        Read1::Closed => true,
        Read1::Packet(0xe0, body) => body.first().is_some_and(|&reason| reason >= 0x80),
        Read1::Packet(..) | Read1::Silent => false,
    };
    assert!(
        refused,
        "conformance-assert: nul-refused (U+0000 in a User Property: {first:02x?})"
    );
}

#[test]
fn a_will_qos_beyond_the_profile_is_refused_then_closed() {
    let broker = Broker::start();
    // Will Flag, Will QoS 2; empty Will Properties, Will Topic, Will Payload.
    let mut tail = vec![0];
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(
            0x10,
            &connect_body(V5, 0x02 | 0x04 | 0x10, b"will-qos2", &tail),
        ),
    );
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80) && closed,
        "conformance-assert: will-qos-refused (Will QoS 2: {first:02x?}, closed {closed})"
    );
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body[1] == 0x9b) && closed,
        "conformance-assert: will-qos-not-supported (0x9B QoS not supported: {first:02x?}, closed {closed})"
    );
}

/// MQTT 3.1.1 has no return code for an unsupported QoS: the same Will
/// QoS 2, outside the profile, is refused with 3 (Server unavailable).
#[test]
fn a_legacy_will_qos_beyond_the_profile_gets_return_code_3_then_close() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(
            0x10,
            &connect_body(V311, 0x02 | 0x04 | 0x10, b"will-qos2", &tail),
        ),
    );
    assert_eq!(first, Read1::Packet(0x20, vec![0, 3]), "the legacy refusal");
    assert!(closed, "the connection is closed after the refusal");
}

#[test]
fn a_connect_with_bytes_after_its_last_field_is_closed() {
    let broker = Broker::start();
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(V5, 0x02, b"trailing", b"\x00")),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: malformed-connect-closed (a byte after the ClientID: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_will_flag_without_its_will_payload_is_closed() {
    let broker = Broker::start();
    // Will Flag, Will QoS 1: Will Properties and Will Topic, then the end.
    let mut tail = vec![0];
    bytes_field(b"will/t", &mut tail);
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(
            0x10,
            &connect_body(V5, 0x02 | 0x04 | 0x08, b"no-payload", &tail),
        ),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: will-payload-required (no Will Payload: {first:02x?}, closed {closed})"
    );
}

// -- MQTT 3.1.1 ---------------------------------------------------------

/// A level-4 CONNECT with CleanSession 1 unless `persistent`.
fn legacy_connect(client_id: &[u8], persistent: bool) -> Vec<u8> {
    packet(
        0x10,
        &connect_body(V311, if persistent { 0 } else { 0x02 }, client_id, &[]),
    )
}

#[test]
fn a_legacy_unacceptable_protocol_level_gets_return_code_1_then_close() {
    let broker = Broker::start();
    // Two levels the broker does not support, one below and one above.
    let wrong: Vec<_> = [3u8, 6]
        .into_iter()
        .map(|level| {
            let (first, closed) = refused_and_closed(
                &broker,
                &packet(0x10, &connect_body(level, 0x02, b"level-other", &[])),
            );
            (level, first, closed)
        })
        .filter(|(_, first, closed)| !(*first == Read1::Packet(0x20, vec![0, 1]) && *closed))
        .collect();
    assert!(
        wrong.is_empty(),
        "conformance-assert: unacceptable-level-code-1 (level, answer, closed: {wrong:02x?})"
    );
}

#[test]
fn a_legacy_empty_client_id_with_clean_session_0_is_identifier_rejected() {
    let broker = Broker::start();
    let (first, closed) = refused_and_closed(&broker, &legacy_connect(b"", true));
    assert!(
        first == Read1::Packet(0x20, vec![0, 2]) && closed,
        "conformance-assert: empty-id-code-2 ({first:02x?}, closed {closed})"
    );
}

#[test]
fn a_legacy_rejected_client_id_is_identifier_rejected() {
    let broker = Broker::start();
    // Longer than the profile admits (1024 bytes).
    let (first, closed) = refused_and_closed(&broker, &legacy_connect(&[b'x'; 1025], false));
    assert!(
        first == Read1::Packet(0x20, vec![0, 2]) && closed,
        "conformance-assert: rejected-id-code-2 ({first:02x?}, closed {closed})"
    );
}

#[test]
fn a_legacy_refusal_is_followed_by_a_close() {
    let broker = Broker::start();
    // Two refusals of different return codes: level 3 (0x01), and an
    // empty ClientId with CleanSession 1, refused by this profile (0x02).
    let refusals = [
        (
            1u8,
            packet(0x10, &connect_body(3, 0x02, b"level-three", &[])),
        ),
        (2, legacy_connect(b"", false)),
    ];
    let mut kept = Vec::new();
    for (code, connect) in refusals {
        let (first, closed) = refused_and_closed(&broker, &connect);
        assert!(
            first == Read1::Packet(0x20, vec![0, code]),
            "conformance-guard: legacy-refusal (return code {code}: {first:02x?})"
        );
        if !closed {
            kept.push(code);
        }
    }
    assert!(
        kept.is_empty(),
        "conformance-assert: refusal-closed (open after the refusal of return code {kept:?})"
    );
}

#[test]
fn a_valid_legacy_connect_gets_return_code_0() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&legacy_connect(b"legacy-ok", false));
    let first = client.read();
    assert_eq!(
        first,
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-assert: success-code-0"
    );
    client.send(&[0xc0, 0]);
    assert_eq!(client.read(), Read1::Packet(0xd0, vec![]), "a PINGRESP");
}

#[test]
fn legacy_client_ids_of_1_to_23_allowed_characters_are_accepted() {
    let broker = Broker::start();
    let alphabet = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut ids: Vec<&[u8]> = alphabet.chunks(23).collect();
    ids.extend([&b"q"[..], &b"7"[..], &b"Z"[..]]);
    assert!(ids.iter().any(|id| id.len() == 23) && ids.iter().any(|id| id.len() == 1));
    for id in ids {
        let mut client = Client::open(&broker);
        client.send(&legacy_connect(id, false));
        let first = client.read();
        assert_eq!(
            first,
            Read1::Packet(0x20, vec![0, 0]),
            "conformance-assert: allowed-id-accepted ({:?}, {} bytes)",
            String::from_utf8_lossy(id),
            id.len()
        );
    }
}

/// MQTT-3.1.3-5 at level 5: ClientIDs of 1 to 23 bytes of the 62 allowed
/// characters (both lengths, digits, lower and upper case) each get a
/// success CONNACK.
#[test]
fn client_ids_of_1_to_23_allowed_characters_are_accepted() {
    let broker = Broker::start();
    let alphabet = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let mut ids: Vec<&[u8]> = alphabet.chunks(23).collect();
    ids.extend([&b"q"[..], &b"7"[..], &b"Z"[..]]);
    assert!(ids.iter().any(|id| id.len() == 23) && ids.iter().any(|id| id.len() == 1));
    for id in ids {
        let mut client = Client::open(&broker);
        client.send(&packet(0x10, &connect_body(V5, 0x02, id, &[])));
        let first = client.read();
        assert!(
            matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [0, 0]),
            "conformance-assert: allowed-id-accepted-v5 ({:?}, {} bytes: {first:02x?})",
            String::from_utf8_lossy(id),
            id.len()
        );
    }
}

/// MQTT-3.2.2-7: a level-5 CONNECT with a User Name, outside this profile,
/// gets a refusing CONNACK (reason >= 0x80) and the connection is closed.
#[test]
fn a_refusing_connack_is_followed_by_the_close() {
    let broker = Broker::start();
    // Four refusals the broker answers with four reason codes of 0x80 or
    // more: a User Name outside the profile (0x83), an empty ClientID
    // (0x85), an Authentication Method (0x8C), Will QoS 2 (0x9B). This
    // broker writes no CONNACK 0x80 a client can provoke.
    let mut user = Vec::new();
    bytes_field(b"user", &mut user);
    let mut will = vec![0];
    bytes_field(b"will/t", &mut will);
    bytes_field(b"gone", &mut will);
    let mut auth = Vec::new();
    bytes_field(b"MQTT", &mut auth);
    auth.extend_from_slice(&[V5, 0x02, 0, 60]);
    let mut properties = vec![0x15];
    bytes_field(b"SCRAM-SHA-1", &mut properties);
    varint(properties.len(), &mut auth);
    auth.extend_from_slice(&properties);
    bytes_field(b"auth-method", &mut auth);
    let refusals = [
        (
            0x83u8,
            packet(0x10, &connect_body(V5, 0x82, b"with-user", &user)),
        ),
        (0x85, packet(0x10, &connect_body(V5, 0x02, b"", &[]))),
        (0x8c, packet(0x10, &auth)),
        (
            0x9b,
            packet(
                0x10,
                &connect_body(V5, 0x02 | 0x04 | 0x10, b"will-qos2", &will),
            ),
        ),
    ];
    let mut kept = Vec::new();
    for (code, connect) in refusals {
        let (first, closed) = refused_and_closed(&broker, &connect);
        assert!(
            matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == code),
            "conformance-guard: refusing-connack (reason {code:#04x}: {first:02x?})"
        );
        if !closed {
            kept.push(code);
        }
    }
    assert!(
        kept.is_empty(),
        "conformance-assert: refusing-connack-closed (open after the refusal of reason {kept:02x?})"
    );
}

/// A malformed level-4 CONNECT: closed without any packet (MQTT 3.1.1
/// MQTT-3.1.4-1 forbids a CONNACK for it). The close must come within the
/// refusal budget from before the TCP connect, before the CONNECT deadline
/// would close the peer anyway: silence until then is `Silent`.
fn legacy_malformed(broker: &Broker, connect: &[u8]) -> Read1 {
    let mut client = Client::open(broker);
    client.send(connect);
    let deadline = client.deadline();
    client.read_until(deadline)
}

#[test]
fn a_legacy_will_qos_without_the_will_flag_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02 | 0x08, b"will-qos-bit", &[])),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: will-qos-without-flag-refused"
    );
}

#[test]
fn a_legacy_will_retain_without_the_will_flag_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(
        &broker,
        &packet(
            0x10,
            &connect_body(V311, 0x02 | 0x20, b"will-retain-bit", &[]),
        ),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: will-retain-without-flag-refused"
    );
}

#[test]
fn legacy_will_fields_without_the_will_flag_are_closed_without_connack() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02, b"will-fields", &tail)),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: will-fields-without-flag-refused"
    );
}

#[test]
fn a_legacy_connect_with_the_reserved_flag_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02 | 0x01, b"reserved-bit", &[])),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: malformed-connect-no-connack"
    );
}

/// A level-4 CONNECT whose User Name is `user`. The profile refuses every
/// User Name of a valid CONNECT (return code 4), so a malformed one is told
/// apart by the absence of any CONNACK; the ClientId and the topics are
/// checked again below the codec and would not show the decoder's rule.
fn legacy_with_user_name(user: &[u8]) -> Vec<u8> {
    let mut tail = Vec::new();
    bytes_field(user, &mut tail);
    packet(0x10, &connect_body(V311, 0x02 | 0x80, b"user-name", &tail))
}

#[test]
fn a_legacy_ill_formed_utf8_string_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(&broker, &legacy_with_user_name(b"well-formed"));
    assert_eq!(
        first,
        Read1::Packet(0x20, vec![0, 4]),
        "conformance-guard: user-name-refused"
    );
    // "/" encoded on two bytes (C0 AF), then a surrogate.
    for user in [&b"a\xc0\xafb"[..], &b"a\xed\xa0\x80b"[..]] {
        let first = legacy_malformed(&broker, &legacy_with_user_name(user));
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: ill-formed-utf8-closed ({user:02x?})"
        );
    }
}

#[test]
fn a_legacy_nul_in_a_string_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(&broker, &legacy_with_user_name(b"a\0b"));
    assert_eq!(first, Read1::Closed, "conformance-assert: nul-closed");
}

// -- Slice 5: CONNECT fields, a second CONNECT, data after a refusal ------

/// A CONNECT whose Protocol Name is `name`, laid out as level `level`.
fn connect_named(name: &[u8], level: u8, client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(name, &mut body);
    body.push(level);
    body.push(0x02);
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
}

/// What follows a second CONNECT sent together with a PINGREQ on a
/// connected client: every read up to a close or a PINGRESP.
fn after_second_connect(client: &mut Client, level: u8) -> Vec<Read1> {
    let mut bytes = packet(0x10, &connect_body(level, 0x02, b"again", &[]));
    bytes.extend_from_slice(&[0xc0, 0]);
    client.send(&bytes);
    let mut reads = Vec::new();
    loop {
        let read = client.read();
        let last = matches!(read, Read1::Closed | Read1::Packet(0xd0, _));
        reads.push(read);
        if last || reads.len() > 4 {
            return reads;
        }
    }
}

/// A refused CONNECT, then in the same write a valid CONNECT and a
/// PINGREQ: the reads up to a close or a PINGRESP. The valid CONNECT names
/// the ClientID `after` with Clean Start 1, so that processing it would
/// also take over a connected client of that ClientID.
fn after_refusal(broker: &Broker, refused: &[u8], level: u8) -> Vec<Read1> {
    let mut client = Client::open(broker);
    let mut bytes = refused.to_vec();
    bytes.extend_from_slice(&packet(0x10, &connect_body(level, 0x02, b"after", &[])));
    bytes.extend_from_slice(&[0xc0, 0]);
    client.send(&bytes);
    // Within the refusal budget from before the TCP connect: a close by the
    // CONNECT deadline is not the refusal's.
    let deadline = client.deadline();
    let mut reads = Vec::new();
    loop {
        let read = client.read_until(deadline);
        let last = matches!(read, Read1::Closed | Read1::Silent | Read1::Packet(0xd0, _));
        reads.push(read);
        if last || reads.len() > 4 {
            return reads;
        }
    }
}

/// Three PINGREQ rounds, 50 ms apart, on a connected client: each read
/// stops at the first packet that is not a PINGRESP or at a close.
fn still_open(client: &mut Client) -> Vec<Read1> {
    let mut reads = Vec::new();
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(50));
        client.send(&[0xc0, 0]);
        let read = client.read();
        let pingresp = read == Read1::Packet(0xd0, vec![]);
        reads.push(read);
        if !pingresp {
            break;
        }
    }
    reads
}

#[test]
fn a_wrong_protocol_name_is_refused_then_closed() {
    let broker = Broker::start();
    let (first, closed) = refused_and_closed(&broker, &connect_named(b"MQIsdp", V5, b"wrong-name"));
    // The broker MAY close at once, or reveal that it is an MQTT server
    // with CONNACK 0x84 (Unsupported Protocol Version) before the close.
    let refusal = first == Read1::Closed
        || matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x84);
    assert!(
        refusal && closed,
        "conformance-assert: protocol-name-refused (Protocol Name MQIsdp: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_connect_with_the_reserved_flag_is_refused_then_closed() {
    let broker = Broker::start();
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(V5, 0x02 | 0x01, b"reserved-bit", &[])),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: reserved-flag-refused (reserved flag 1: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_user_name_without_its_flag_is_refused_then_closed() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"user", &mut tail);
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(V5, 0x02, b"no-user-flag", &tail)),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: user-name-absent (a User Name without its flag: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_password_without_its_flag_is_refused_then_closed() {
    let broker = Broker::start();
    // Not UTF-8: these bytes can only be read as binary data.
    let mut tail = Vec::new();
    bytes_field(b"\xff\xfe", &mut tail);
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(V5, 0x02, b"no-pass-flag", &tail)),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: password-absent (a Password without its flag: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_second_connect_closes_the_connection_without_a_second_connack() {
    let broker = Broker::start();
    let mut client = connected_v5(&broker, b"twice");
    let reads = after_second_connect(&mut client, V5);
    assert!(
        !reads
            .iter()
            .any(|read| matches!(read, Read1::Packet(0x20, _))),
        "conformance-assert: no-second-connack ({reads:02x?})"
    );
    // The second CONNECT is a Protocol Error: a DISCONNECT 0x82 may precede
    // the close, and no other reason (the PINGREQ sent with it cannot cause
    // a close; an open connection answers it).
    let rest: Vec<_> = reads
        .iter()
        .filter(|read| !matches!(read, Read1::Packet(0xe0, body) if body.first() == Some(&0x82)))
        .collect();
    assert!(
        rest == [&Read1::Closed],
        "conformance-assert: second-connect-closed ({reads:02x?})"
    );
}

#[test]
fn data_after_a_refused_connect_is_not_processed() {
    let broker = Broker::start();
    let mut tail = vec![0];
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let refused = packet(
        0x10,
        &connect_body(V5, 0x02 | 0x04 | 0x10, b"refused", &tail),
    );
    let mut holder = connected_v5(&broker, b"after");
    let reads = after_refusal(&broker, &refused, V5);
    assert!(
        matches!(reads.first(), Some(Read1::Packet(0x20, body)) if body.len() >= 2 && body[1] >= 0x80),
        "conformance-guard: connect-refused ({reads:02x?})"
    );
    let holder_reads = still_open(&mut holder);
    assert!(
        reads[1..] == [Read1::Closed]
            && holder_reads.len() == 3
            && holder_reads
                .iter()
                .all(|read| *read == Read1::Packet(0xd0, vec![])),
        "conformance-assert: refused-input-ignored (a CONNECT of the ClientID in use and a PINGREQ after the refusal: {reads:02x?}; the holder of that ClientID then reads {holder_reads:02x?})"
    );
}

#[test]
fn an_empty_client_id_is_refused_then_closed() {
    let broker = Broker::start();
    let (first, closed) =
        refused_and_closed(&broker, &packet(0x10, &connect_body(V5, 0x02, b"", &[])));
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x85),
        "conformance-guard: client-id-refusal ({first:02x?})"
    );
    assert!(
        closed,
        "conformance-assert: client-id-refused-closed (after {first:02x?}, the connection stayed open)"
    );
}

#[test]
fn a_legacy_wrong_protocol_name_is_not_accepted() {
    let broker = Broker::start();
    // The 3.1 name, the right name in lower case, and a near match.
    let accepted: Vec<_> = [&b"MQIsdp"[..], b"mqtt", b"MQTTx"]
        .into_iter()
        .map(|name| {
            let (first, closed) =
                refused_and_closed(&broker, &connect_named(name, V311, b"wrong-name"));
            (String::from_utf8_lossy(name).into_owned(), first, closed)
        })
        .filter(|(_, first, closed)| is_success(first) || !closed)
        .collect();
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-protocol-name-refused (name, answer, closed: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_will_flag_without_its_will_message_is_closed_without_connack() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"will/t", &mut tail);
    let first = legacy_malformed(
        &broker,
        &packet(
            0x10,
            &connect_body(V311, 0x02 | 0x04 | 0x08, b"no-message", &tail),
        ),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: legacy-will-message-required"
    );
}

#[test]
fn a_legacy_user_name_without_its_flag_is_closed_without_connack() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"user", &mut tail);
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02, b"no-user-flag", &tail)),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: legacy-user-name-absent"
    );
}

#[test]
fn a_legacy_password_without_its_flag_is_closed_without_connack() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"\xff\xfe", &mut tail);
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02, b"no-pass-flag", &tail)),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: legacy-password-absent"
    );
}

#[test]
fn a_legacy_password_without_a_user_name_is_closed_without_connack() {
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"pw", &mut tail);
    let first = legacy_malformed(
        &broker,
        &packet(0x10, &connect_body(V311, 0x02 | 0x40, b"pass-alone", &tail)),
    );
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: legacy-password-needs-user-name"
    );
}

#[test]
fn a_legacy_second_connect_closes_the_connection() {
    let broker = Broker::start();
    let mut client = Client::open(&broker);
    client.send(&legacy_connect(b"twice", false));
    let first = client.read();
    assert_eq!(
        first,
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: connected"
    );
    let reads = after_second_connect(&mut client, V311);
    assert!(
        reads == [Read1::Closed],
        "conformance-assert: legacy-second-connect-closed ({reads:02x?})"
    );
}

#[test]
fn legacy_data_after_a_refused_connect_is_not_processed() {
    let broker = Broker::start();
    let mut holder = Client::open(&broker);
    holder.send(&legacy_connect(b"after", false));
    let first = holder.read();
    assert_eq!(
        first,
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: connected"
    );
    let reads = after_refusal(&broker, &legacy_connect(b"", true), V311);
    assert!(
        reads.first() == Some(&Read1::Packet(0x20, vec![0, 2])),
        "conformance-guard: connect-refused ({reads:02x?})"
    );
    let holder_reads = still_open(&mut holder);
    assert!(
        reads[1..] == [Read1::Closed]
            && holder_reads.len() == 3
            && holder_reads
                .iter()
                .all(|read| *read == Read1::Packet(0xd0, vec![])),
        "conformance-assert: legacy-refused-input-ignored (a CONNECT of the ClientID in use and a PINGREQ after the refusal: {reads:02x?}; the holder of that ClientID then reads {holder_reads:02x?})"
    );
}

#[test]
fn an_unsupported_authentication_method_is_refused_then_closed() {
    let broker = Broker::start();
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(V5);
    body.push(0x02);
    body.extend_from_slice(&60u16.to_be_bytes());
    let mut properties = vec![0x15];
    bytes_field(b"SCRAM-SHA-1", &mut properties);
    varint(properties.len(), &mut body);
    body.extend_from_slice(&properties);
    bytes_field(b"auth-method", &mut body);
    let (first, closed) = refused_and_closed(&broker, &packet(0x10, &body));
    // The broker MAY answer with CONNACK 0x8C or 0x87 before the close it
    // MUST make; any other answer is not this clause's refusal.
    assert!(
        first == Read1::Closed
            || matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && matches!(body[1], 0x8c | 0x87)),
        "conformance-guard: auth-method-refusal ({first:02x?})"
    );
    assert!(
        closed,
        "conformance-assert: auth-method-refused-closed (after {first:02x?}, the connection stayed open)"
    );
}

/// A CONNECT at `level` with a Will (QoS 1) whose topic is `topic`.
fn with_will_topic(level: u8, topic: &[u8]) -> Vec<u8> {
    let mut tail = Vec::new();
    if level == V5 {
        tail.push(0);
    }
    bytes_field(topic, &mut tail);
    bytes_field(b"gone", &mut tail);
    packet(
        0x10,
        &connect_body(level, 0x02 | 0x04 | 0x08, b"will-topic", &tail),
    )
}

#[test]
fn an_ill_formed_utf8_will_topic_is_refused_then_closed() {
    let broker = Broker::start();
    let mut control = Client::open(&broker);
    control.send(&with_will_topic(V5, b"w/ok"));
    let first = control.read();
    assert!(
        is_success(&first),
        "conformance-guard: will-topic-accepted ({first:02x?})"
    );
    let (first, closed) = refused_and_closed(&broker, &with_will_topic(V5, b"w/\xff"));
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: will-topic-utf8 (Will Topic w/FF: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_legacy_ill_formed_utf8_will_topic_is_closed_without_connack() {
    let broker = Broker::start();
    let first = legacy_malformed(&broker, &with_will_topic(V311, b"w/\xff"));
    assert_eq!(
        first,
        Read1::Closed,
        "conformance-assert: legacy-will-topic-utf8"
    );
}

#[test]
fn a_legacy_taken_over_connection_is_closed_without_a_packet() {
    let broker = Broker::start();
    let mut old = Client::open(&broker);
    old.send(&legacy_connect(b"taken", false));
    assert_eq!(
        old.read(),
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: connected"
    );
    // The old connection is judged before the new CONNACK is read: a broker
    // that keeps it open may not complete the new one.
    let mut new = Client::open(&broker);
    new.send(&legacy_connect(b"taken", false));
    assert!(
        old.closed_within(Duration::from_secs(3)),
        "conformance-assert: legacy-takeover-closed"
    );
    assert_eq!(
        new.read(),
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: new-connected"
    );
}

/// Keep Alive `keep_alive` s and no Server Keep Alive in the CONNACK: how
/// long after its last packet the silent client is closed.
fn silent_client_closed_after(keep_alive: u16) -> Duration {
    let broker = Broker::start();
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[V5, 0x02]);
    body.extend_from_slice(&keep_alive.to_be_bytes());
    body.push(0);
    bytes_field(b"keep-alive", &mut body);
    let mut client = Client::open(&broker);
    client.send(&packet(0x10, &body));
    let connack = client.read();
    let Read1::Packet(0x20, connack) = connack else {
        panic!("conformance-guard: connected ({connack:02x?})");
    };
    // The property list of the CONNACK, without a Server Keep Alive (0x13).
    let mut at = 3;
    let mut ids = Vec::new();
    while at < connack.len() {
        let id = connack[at];
        ids.push(id);
        at += 1 + match id {
            0x21 | 0x22 => 2,
            0x27 => 4,
            0x13 => 2,
            _ => 1,
        };
    }
    assert!(
        connack[1] == 0 && !ids.contains(&0x13),
        "conformance-guard: no-server-keep-alive ({connack:02x?})"
    );
    client
        .stream
        .set_read_timeout(Some(Duration::from_secs(8)))
        .unwrap();
    client.send(&[0xc0, 0]);
    assert_eq!(client.read(), Read1::Packet(0xd0, vec![]), "a PINGRESP");
    let sent = std::time::Instant::now();
    let mut rest = Vec::new();
    let end = loop {
        match client.read() {
            Read1::Closed => break sent.elapsed(),
            Read1::Packet(first, body) => rest.push((first, body)),
            Read1::Silent => unreachable!("a read without a limit is never silent"),
        }
    };
    assert!(
        rest.iter().all(|(first, _)| *first == 0xe0),
        "conformance-guard: nothing-but-disconnect ({rest:02x?})"
    );
    end
}

/// Keep Alive 1 s, then 2 s: each silent client is closed one and a half
/// Keep Alive after its last packet, and soon after (the bounds of the
/// runtime's Keep Alive tests, with margin). The second value refuses a
/// broker that enforces a fixed interval whatever the client asked.
#[test]
fn the_client_keep_alive_is_the_one_enforced() {
    let one = silent_client_closed_after(1);
    let two = silent_client_closed_after(2);
    assert!(
        one >= Duration::from_millis(1500)
            && one < Duration::from_millis(2500)
            && two >= Duration::from_millis(3000)
            && two < Duration::from_millis(4000),
        "conformance-assert: client-keep-alive-used (closed {one:?} after the last packet at Keep Alive 1 s, {two:?} at 2 s)"
    );
}

/// A refused CONNECT of a ClientID whose session is stored (Will QoS 2,
/// Clean Start 0) gets Session Present 0.
fn refusal_with_a_stored_session(level: u8) -> Read1 {
    let broker = Broker::start();
    let mut stored = Vec::new();
    bytes_field(b"MQTT", &mut stored);
    stored.extend_from_slice(&[level, 0x00, 0, 60]);
    if level == V5 {
        stored.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
    }
    bytes_field(b"stored", &mut stored);
    let mut first = Client::open(&broker);
    first.send(&packet(0x10, &stored));
    assert!(is_success(&first.read()), "conformance-guard: connected");
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut again = Client::open(&broker);
    again.send(&packet(0x10, &stored));
    assert!(
        matches!(again.read(), Read1::Packet(0x20, body) if body[0] == 1),
        "conformance-guard: session-stored"
    );
    drop(again);
    let mut tail = Vec::new();
    if level == V5 {
        tail.push(0);
    }
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[level, 0x04 | 0x10, 0, 60]);
    if level == V5 {
        body.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
    }
    bytes_field(b"stored", &mut body);
    body.extend_from_slice(&tail);
    let mut refused = Client::open(&broker);
    refused.send(&packet(0x10, &body));
    refused.read()
}

#[test]
fn a_refusal_connack_has_session_present_0() {
    let read = refusal_with_a_stored_session(V5);
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80),
        "conformance-guard: refused ({read:02x?})"
    );
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body[0] == 0),
        "conformance-assert: refusal-session-present-0 ({read:02x?})"
    );
}

#[test]
fn a_legacy_refusal_connack_has_session_present_0() {
    let read = refusal_with_a_stored_session(V311);
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body.len() == 2 && body[1] != 0),
        "conformance-guard: refused ({read:02x?})"
    );
    assert!(
        matches!(&read, Read1::Packet(0x20, body) if body[0] == 0),
        "conformance-assert: legacy-refusal-session-present-0 ({read:02x?})"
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

// -- The read helper itself -----------------------------------------------

/// `read_until` reports a close only on end of stream or a reset before
/// its deadline: silence, and a packet that begins after the deadline, are
/// `Silent`, never a close.
#[test]
fn the_read_helper_reports_a_close_only_before_its_deadline() {
    use std::net::TcpListener;
    let serve = |behaviour: fn(TcpStream)| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || behaviour(listener.accept().unwrap().0));
        (addr, server)
    };
    // Closed at once: a close.
    let (addr, server) = serve(drop);
    let mut client = Client::open_at(addr);
    let deadline = client.started + Duration::from_millis(500);
    assert_eq!(client.read_until(deadline), Read1::Closed);
    server.join().unwrap();
    // A packet at once: the packet.
    let (addr, server) = serve(|mut stream| stream.write_all(&[0x20, 2, 0, 1]).unwrap());
    let mut client = Client::open_at(addr);
    let deadline = client.started + Duration::from_millis(500);
    assert_eq!(client.read_until(deadline), Read1::Packet(0x20, vec![0, 1]));
    server.join().unwrap();
    // A packet, then a close, after the deadline: silence, at the deadline.
    let (addr, server) = serve(|mut stream| {
        std::thread::sleep(Duration::from_millis(600));
        stream.write_all(&[0x20, 2, 0, 1]).unwrap();
    });
    let mut client = Client::open_at(addr);
    let deadline = client.started + Duration::from_millis(300);
    assert_eq!(client.read_until(deadline), Read1::Silent);
    assert!(Instant::now() < client.started + Duration::from_millis(550));
    // The deadline is absolute: a second read after it is silent at once.
    assert_eq!(client.read_until(deadline), Read1::Silent);
    server.join().unwrap();
}
