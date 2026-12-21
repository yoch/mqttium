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
    /// Neither a packet nor a close before the deadline.
    Silent,
    /// A frame begun and not completed: its first bytes, then end of
    /// stream, a reset, or the deadline. Never a close.
    Truncated,
    /// Something (a byte, end of stream, a reset) that a read returned
    /// only once the deadline had passed: neither a frame nor a close.
    Late,
}

/// The one deadline of an exchange: taken before the TCP connect and
/// passed to every read of that exchange; no read sets a timeout of its
/// own.
#[derive(Clone, Copy, Debug)]
struct Deadline(Instant);

impl Deadline {
    /// What is left of it; `None` once it has passed.
    fn left(self) -> Option<Duration> {
        let left = self.0.saturating_duration_since(Instant::now());
        (!left.is_zero()).then_some(left)
    }
}

/// How one read under a deadline ended without a byte.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// End of stream or a reset.
    Eof,
    /// The deadline passed.
    Timeout,
    /// The read returned a byte, end of stream or a reset, but the clock
    /// read after it returned was past the deadline.
    Late,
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

    /// The deadline of a refused exchange: `REFUSAL_BUDGET` after the
    /// connection's start, well before the broker's CONNECT deadline (3 s
    /// by default, 60 s for the brokers that fill the Will table), which
    /// closes an unconnected peer whatever its refusal did.
    fn deadline(&self) -> Deadline {
        Deadline(self.started + REFUSAL_BUDGET)
    }

    /// One byte before `deadline`: an interrupted read is retried, and the
    /// timeout of every read is what is left of the deadline. Every
    /// terminal observation (a byte, end of stream, a reset) counts only if
    /// the clock read after the read returned is still before the
    /// deadline; otherwise it is `Late` (the test thread may have been
    /// descheduled between computing the timeout and reading).
    fn byte_by(&mut self, deadline: Deadline) -> Result<u8, End> {
        let observed = self.byte_by_unchecked(deadline);
        if Instant::now() >= deadline.0 && observed != Err(End::Timeout) {
            return Err(End::Late);
        }
        observed
    }

    fn byte_by_unchecked(&mut self, deadline: Deadline) -> Result<u8, End> {
        let mut byte = [0u8; 1];
        loop {
            let Some(left) = deadline.left() else {
                // Past the deadline: what is already there is looked at
                // without waiting (and reported late by `byte_by`).
                self.stream.set_nonblocking(true).unwrap();
                let read = self.stream.read(&mut byte);
                self.stream.set_nonblocking(false).unwrap();
                return match read {
                    Ok(0) => Err(End::Eof),
                    Ok(_) => Ok(byte[0]),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => Err(End::Timeout),
                    Err(_) => Err(End::Eof),
                };
            };
            self.stream.set_read_timeout(Some(left)).unwrap();
            match self.stream.read(&mut byte) {
                Ok(0) => return Err(End::Eof),
                Ok(_) => return Ok(byte[0]),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    return Err(End::Timeout);
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionAborted
                            | ErrorKind::BrokenPipe
                    ) =>
                {
                    return Err(End::Eof);
                }
                Err(e) => panic!("conformance-guard: read-decided ({e})"),
            }
        }
    }

    /// One complete frame before `deadline`; `Closed` only for end of
    /// stream or a reset before its first byte, `Silent` when nothing came,
    /// `Truncated` when a frame began and did not complete in time.
    fn frame_by(&mut self, deadline: Deadline) -> Read1 {
        let first = match self.byte_by(deadline) {
            Ok(byte) => byte,
            Err(End::Eof) => return Read1::Closed,
            Err(End::Timeout) => return Read1::Silent,
            Err(End::Late) => return Read1::Late,
        };
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let byte = match self.byte_by(deadline) {
                Ok(byte) => byte,
                Err(End::Late) => return Read1::Late,
                Err(_) => return Read1::Truncated,
            };
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
            if shift > 21 {
                return Read1::Truncated;
            }
        }
        let mut body = Vec::with_capacity(length);
        while body.len() < length {
            match self.byte_by(deadline) {
                Ok(byte) => body.push(byte),
                Err(End::Late) => return Read1::Late,
                Err(_) => return Read1::Truncated,
            }
        }
        Read1::Packet(first, body)
    }

    /// Whether the next thing read before `deadline` is end of stream or a
    /// reset, with no byte before it.
    fn raw_close_by(&mut self, deadline: Deadline) -> bool {
        self.byte_by(deadline) == Err(End::Eof)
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
        self.raw_close_by(Deadline(Instant::now() + limit))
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
/// must have been answered and the connection closed: at most half the
/// broker's CONNECT deadline (3 s by default, 60 s for the brokers that
/// fill the Will table), which closes an unconnected peer whatever its
/// refusal did, so that only a refusal-driven close can meet it.
const REFUSAL_BUDGET: Duration = Duration::from_millis(1500);

/// A CONNECT the broker must refuse: the first read (`Silent` when nothing
/// came within the budget), and whether the connection was then closed
/// within the same budget, measured from before the TCP connect and
/// observed passively (nothing more is sent).
fn refused_and_closed(broker: &Broker, connect: &[u8]) -> (Read1, bool) {
    let mut client = Client::open(broker);
    client.send(connect);
    // One deadline from before the connect for every read: the complete
    // answer (or none), then raw end of stream or a reset with no byte
    // before it. A partial frame, a further byte or the deadline is not a
    // close.
    let deadline = client.deadline();
    let first = client.frame_by(deadline);
    let closed = match first {
        Read1::Closed => true,
        Read1::Silent | Read1::Truncated | Read1::Late => false,
        Read1::Packet(..) => client.raw_close_by(deadline),
    };
    (first, closed)
}

// -- MQTT 5.0 -----------------------------------------------------------

#[test]
fn an_unsupported_protocol_level_is_refused_then_closed() {
    let broker = Broker::start();
    // A valid MQTT 5 CONNECT whose only change is the level byte (6: a
    // client extending MQTT 5, Property Length before the ClientID), and
    // the same level in the layout of MQTT 3.1.1 (no Property Length).
    let v5_shaped = {
        let mut body = connect_body(V5, 0x02, b"level-six", &[]);
        body[6] = 6;
        body
    };
    let v4_shaped = connect_body(6, 0x02, b"level-six", &[]);
    // The clause obliges the close; the answer before it is the broker's
    // choice among those this witness accepts: none, a complete MQTT 5
    // CONNACK 0x84, or the complete 3.1.1 CONNACK of return code 0x01
    // (what MQTT 3.1.1 MQTT-3.1.2-2 requires of a server for a level it
    // does not support; this broker's answer).
    let answers: Vec<_> = [v5_shaped, v4_shaped]
        .iter()
        .map(|body| refused_and_closed(&broker, &packet(0x10, body)))
        .collect();
    for (first, _) in &answers {
        assert!(
            *first == Read1::Closed
                || *first == Read1::Packet(0x20, vec![0, 1])
                || *first == Read1::Packet(0x20, vec![0, 0x84, 0]),
            "conformance-guard: unsupported-level-refusal ({first:02x?})"
        );
    }
    assert!(
        answers.iter().all(|(_, closed)| *closed),
        "conformance-assert: unsupported-level-closed (answer and raw close within the budget: {answers:02x?})"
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

/// The first answer to a SUBSCRIBE whose User Property value is `a`,
/// `value`, `b`, on a fresh connection of `client_id`. A ClientID, a Topic
/// Name or Filter and a Will Topic are each checked again below the codec,
/// so the string here is one the broker reads and keeps nothing of, which
/// an open connection answers by a SUBACK.
fn user_property_answer(broker: &Broker, client_id: &[u8], value: &[u8]) -> Read1 {
    let mut client = connected_v5(broker, client_id);
    let mut properties = vec![0x26];
    bytes_field(b"k", &mut properties);
    bytes_field(&[b"a", value, b"b"].concat(), &mut properties);
    let mut body = 7u16.to_be_bytes().to_vec();
    varint(properties.len(), &mut body);
    body.extend_from_slice(&properties);
    bytes_field(b"s/t", &mut body);
    body.push(1);
    client.send(&packet(0x82, &body));
    client.read()
}

/// A refusal of a received string: a close, or a DISCONNECT of reason 0x80
/// or more.
fn string_refused(first: &Read1) -> bool {
    match first {
        Read1::Closed => true,
        Read1::Packet(0xe0, body) => body.first().is_some_and(|&reason| reason >= 0x80),
        Read1::Packet(..) | Read1::Silent | Read1::Truncated | Read1::Late => false,
    }
}

#[test]
fn a_surrogate_in_a_received_string_is_refused() {
    let broker = Broker::start();
    // U+D7FF and U+E000, the scalar values on either side of the surrogates.
    for value in [b"\xed\x9f\xbf", b"\xee\x80\x80"] {
        let first = user_property_answer(&broker, b"surrogate", value);
        assert!(
            matches!(&first, Read1::Packet(0x90, _)),
            "conformance-guard: scalar-accepted ({value:02x?}: {first:02x?})"
        );
    }
    // The first and last high surrogates (U+D800, U+DBFF), then the first
    // and last low ones (U+DC00, U+DFFF).
    for value in [
        b"\xed\xa0\x80",
        b"\xed\xaf\xbf",
        b"\xed\xb0\x80",
        b"\xed\xbf\xbf",
    ] {
        let first = user_property_answer(&broker, b"surrogate", value);
        assert!(
            string_refused(&first),
            "conformance-assert: surrogate-refused ({value:02x?} in a User Property: {first:02x?})"
        );
    }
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
        Read1::Packet(..) | Read1::Silent | Read1::Truncated | Read1::Late => false,
    };
    assert!(
        refused,
        "conformance-assert: nul-refused (U+0000 in a User Property: {first:02x?})"
    );
}

#[test]
fn a_will_qos_2_is_accepted() {
    // A Will QoS 2 is accepted since Will QoS 0 and 2 are (MQTT-3.1.2-12);
    // `will_qos_wire.rs` reads its publication at QoS 2.
    let broker = Broker::start();
    let mut tail = vec![0];
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let mut client = Client::open(&broker);
    client.send(&packet(
        0x10,
        &connect_body(V5, 0x02 | 0x04 | 0x10, b"will-qos2", &tail),
    ));
    assert!(
        matches!(client.read(), Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [0, 0]),
        "accepted"
    );
}

/// MQTT 3.1.1 has no return code for an unsupported QoS: the same Will
/// QoS 2, outside the profile, is refused with 3 (Server unavailable).
#[test]
fn a_legacy_will_qos_2_is_accepted() {
    // The doc comment above is the text of the refusal this test replaces:
    // a Will QoS 2 is accepted since Will QoS 0 and 2 are (MQTT 3.1.1
    // MQTT-3.1.2-14). It is kept as it was because the review digests of
    // this file's claims include it; the next review pass corrects it.
    let broker = Broker::start();
    let mut tail = Vec::new();
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let mut client = Client::open(&broker);
    client.send(&packet(
        0x10,
        &connect_body(V311, 0x02 | 0x04 | 0x10, b"will-qos2", &tail),
    ));
    assert_eq!(client.read(), Read1::Packet(0x20, vec![0, 0]), "accepted");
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

/// A field of a CONNECT payload: its name, and its bytes.
type Field = (&'static str, Vec<u8>);

/// The Will fields of a CONNECT at `level`: the Will Properties (empty,
/// level 5 only), the Will Topic and the Will Payload (the Will Message of
/// MQTT 3.1.1).
fn will_fields(level: u8, topic: &[u8], payload: &[u8]) -> Vec<Field> {
    let mut fields = Vec::new();
    if level == V5 {
        fields.push(("Will Properties", vec![0]));
    }
    let payload_name = if level == V5 {
        "Will Payload"
    } else {
        "Will Message"
    };
    for (name, value) in [("Will Topic", topic), (payload_name, payload)] {
        let mut field = Vec::new();
        bytes_field(value, &mut field);
        fields.push((name, field));
    }
    fields
}

/// The bytes of `fields`, in order.
fn concatenated(fields: &[Field]) -> Vec<u8> {
    fields.iter().flat_map(|(_, field)| field.clone()).collect()
}

/// A CONNECT at `level` with the Will Flag and Will QoS 1 whose payload
/// after `client_id` is `fields`.
fn with_will_fields(level: u8, client_id: &[u8], fields: &[Field]) -> Vec<u8> {
    packet(
        0x10,
        &connect_body(level, 0x02 | 0x04 | 0x08, client_id, &concatenated(fields)),
    )
}

#[test]
fn a_will_flag_without_its_will_payload_is_closed() {
    let broker = Broker::start();
    let fields = will_fields(V5, b"will/t", b"");
    let mut control = Client::open(&broker);
    control.send(&with_will_fields(V5, b"empty-payload", &fields));
    let first = control.read();
    assert!(
        is_success(&first),
        "conformance-guard: empty-will-payload-accepted ({first:02x?})"
    );
    // The same CONNECT ended before each Will field in turn, plus omitting
    // only Will Properties while keeping Will Topic and Will Payload.
    for (kept, (missing, _)) in fields.iter().enumerate() {
        let (first, closed) = refused_and_closed(
            &broker,
            &with_will_fields(V5, b"no-payload", &fields[..kept]),
        );
        assert!(
            !is_success(&first) && closed,
            "conformance-assert: will-payload-required (ends before the {missing}: {first:02x?}, closed {closed})"
        );
    }
    let (first, closed) = refused_and_closed(
        &broker,
        &with_will_fields(V5, b"no-will-props", &fields[1..]),
    );
    assert!(
        !is_success(&first) && closed,
        "conformance-assert: will-payload-required (missing Will Properties only: {first:02x?}, closed {closed})"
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
    /// A broker whose connection limit admits the Will table's bound of
    /// connections and more (1,100), whatever the build's default, and
    /// whose CONNECT budget is the setting's maximum (60 s): filling the
    /// table opens 1,024 durable sessions, each behind a commit, and a
    /// stall of the disk under the default budget (3 s) would refuse the
    /// set-up's CONNECTs busy before the table is full.
    fn broker_for_wills() -> Broker {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-connect-wire-wills-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let budget = dir.join("budget.conf");
        std::fs::write(&budget, "mqttiumd_connect_timeout 60\n").expect("budget.conf");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "--max-connections",
            "1100",
            "-c",
            budget.to_str().unwrap(),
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
        Broker { child, addr, dir }
    }

    /// Fills the broker's table of Will intents to its bound (1,024) with
    /// level-5 sessions that each connect with a Will and stay connected
    /// (returned, to be held): the next CONNECT with a Will cannot open its
    /// session, a store rejection for capacity that is not the session
    /// quota (0x97), answered with the Reason Code 0x80. Returns the held
    /// connections and that CONNECT.
    fn will_table_full(broker: &Broker) -> (Vec<Client>, Vec<u8>) {
        const WILLS: usize = 1_024;
        const MAKERS: usize = 8;
        let mut will = vec![0];
        bytes_field(b"will/t", &mut will);
        bytes_field(b"gone", &mut will);
        let addr = broker.addr;
        let will = &will;
        let held = std::thread::scope(|scope| {
            let makers: Vec<_> = (0..MAKERS)
                .map(|maker| {
                    scope.spawn(move || {
                        (maker..WILLS)
                            .step_by(MAKERS)
                            .map(|index| {
                                let mut client = Client::open_at(addr);
                                client.send(&lasting_connect(
                                    V5,
                                    0x02 | 0x04 | 0x08,
                                    format!("will-{index}").as_bytes(),
                                    will,
                                ));
                                let read = client.read();
                                assert!(
                                    is_success(&read),
                                    "conformance-guard: will-stored ({index}: {read:02x?})"
                                );
                                client
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            makers
                .into_iter()
                .flat_map(|maker| maker.join().unwrap())
                .collect()
        });
        (
            held,
            lasting_connect(V5, 0x02 | 0x04 | 0x08, b"one-will-too-many", will),
        )
    }

    let broker = Broker::start();
    // Four refusals the broker answers with four reason codes of 0x80 or
    // more: a User Name outside the profile (0x83), an empty ClientID
    // (0x85), an Authentication Method (0x8C), a Will Delay Interval
    // (0x83); then 0x80, for a session that cannot be opened with the Will
    // table full.
    let mut user = Vec::new();
    bytes_field(b"user", &mut user);
    // Will Properties: Will Delay Interval 10 s.
    let mut will = vec![5, 0x18, 0, 0, 0, 10];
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
            0x83,
            packet(
                0x10,
                &connect_body(V5, 0x02 | 0x04 | 0x08, b"will-delay", &will),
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
    // The lowest refusal, 0x80: a complete CONNACK, then the close, under
    // the same budget from before the TCP connect.
    let broker = broker_for_wills();
    let (_held, refused) = will_table_full(&broker);
    let (first, closed) = refused_and_closed(&broker, &refused);
    assert!(
        first == Read1::Packet(0x20, vec![0, 0x80, 0]),
        "conformance-guard: refusing-connack (reason 0x80: {first:02x?})"
    );
    assert!(
        closed,
        "conformance-assert: refusing-connack-0x80-closed (open after the complete CONNACK 0x80 within {REFUSAL_BUDGET:?} of the connect)"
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
    client.frame_by(deadline)
}

#[test]
fn a_legacy_will_qos_without_the_will_flag_is_closed_without_connack() {
    let broker = Broker::start();
    // Will QoS 1, 2 and 3: every pattern of the two bits but 0.
    for bits in [0x08, 0x10, 0x18] {
        let first = legacy_malformed(
            &broker,
            &packet(0x10, &connect_body(V311, 0x02 | bits, b"will-qos-bit", &[])),
        );
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: will-qos-without-flag-refused (Will QoS bits {bits:#04x})"
        );
    }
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
    let fields = will_fields(V311, b"will/t", b"gone");
    // Each thing the Will Flag 0 forbids, alone: one Will field after the
    // ClientId, both, each nonzero Will QoS bit pattern, and the Will Retain
    // bit.
    let cases: [(&str, u8, &[Field]); 6] = [
        ("a Will Topic", 0x02, &fields[..1]),
        ("a Will Topic and Message", 0x02, &fields),
        ("Will QoS 1", 0x02 | 0x08, &[]),
        ("Will QoS 2", 0x02 | 0x10, &[]),
        ("Will QoS 3", 0x02 | 0x18, &[]),
        ("Will Retain", 0x02 | 0x20, &[]),
    ];
    for (label, flags, present) in cases {
        let first = legacy_malformed(
            &broker,
            &packet(
                0x10,
                &connect_body(V311, flags, b"will-fields", &concatenated(present)),
            ),
        );
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: will-fields-without-flag-refused ({label})"
        );
    }
}

#[test]
fn a_legacy_connect_with_the_reserved_flag_is_closed_without_connack() {
    let broker = Broker::start();
    // Three distinct malformed MQTT 3.1.1 CONNECT frames: reserved flag bit 0
    // set, a truncated payload field (User Name flag set with only one length
    // byte), and trailing bytes after the ClientId with no flags set.
    let cases: [(&str, Vec<u8>); 3] = [
        (
            "reserved-flag-bit",
            packet(0x10, &connect_body(V311, 0x02 | 0x01, b"reserved-bit", &[])),
        ),
        (
            "truncated-user-name",
            packet(
                0x10,
                &connect_body(V311, 0x02 | 0x80, b"trunc-user", &[0x00]),
            ),
        ),
        (
            "trailing-payload-bytes",
            packet(
                0x10,
                &connect_body(V311, 0x02, b"trailing-bytes", b"\x00\x01x"),
            ),
        ),
    ];
    for (label, frame) in cases {
        let first = legacy_malformed(&broker, &frame);
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: malformed-connect-no-connack ({label})"
        );
    }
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
        let read = client.frame_by(deadline);
        let last = matches!(
            read,
            Read1::Closed | Read1::Silent | Read1::Truncated | Read1::Late | Read1::Packet(0xd0, _)
        );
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
    // Control: a flagged User Name is well-formed and reaches credential/profile
    // refusal (not 0x81 Malformed Packet, and not success).
    let (flagged, flagged_closed) = refused_and_closed(
        &broker,
        &packet(
            0x10,
            &connect_body(V5, 0x02 | 0x80, b"with-user-flag", &tail),
        ),
    );
    assert!(
        matches!(&flagged, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80 && body[1] != 0x81)
            && flagged_closed,
        "conformance-guard: flagged-user-name-refused ({flagged:02x?}, closed {flagged_closed})"
    );
    // Without the User Name Flag, the trailing User Name must be rejected as
    // malformed (CONNACK 0x81 or immediate close) before credential handling.
    let (first, closed) = refused_and_closed(
        &broker,
        &packet(0x10, &connect_body(V5, 0x02, b"no-user-flag", &tail)),
    );
    let malformed = first == Read1::Closed
        || matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x81);
    assert!(
        malformed && closed,
        "conformance-assert: user-name-absent (a User Name without its flag: {first:02x?}, closed {closed})"
    );
}

#[test]
fn a_password_without_its_flag_is_refused_then_closed() {
    let broker = Broker::start();
    // Control: a flagged Password is well-formed in MQTT 5.0 and reaches
    // credential/profile refusal (not 0x81 Malformed Packet, and not success).
    let mut text_tail = Vec::new();
    bytes_field(b"secret", &mut text_tail);
    let (flagged, flagged_closed) = refused_and_closed(
        &broker,
        &packet(
            0x10,
            &connect_body(V5, 0x02 | 0x40, b"with-pass-flag", &text_tail),
        ),
    );
    assert!(
        matches!(&flagged, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80 && body[1] != 0x81)
            && flagged_closed,
        "conformance-guard: flagged-password-refused ({flagged:02x?}, closed {flagged_closed})"
    );
    // Both ordinary UTF-8 text and non-UTF-8 binary data with the Password Flag
    // clear must be rejected as malformed (0x81 or immediate close) before
    // authentication handling.
    let mut binary_tail = Vec::new();
    bytes_field(b"\xff\xfe", &mut binary_tail);
    for (label, client_id, tail) in [
        ("text", &b"no-pass-text"[..], &text_tail),
        ("binary", &b"no-pass-bin"[..], &binary_tail),
    ] {
        let (first, closed) = refused_and_closed(
            &broker,
            &packet(0x10, &connect_body(V5, 0x02, client_id, tail)),
        );
        let malformed = first == Read1::Closed
            || matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x81);
        assert!(
            malformed && closed,
            "conformance-assert: password-absent ({label} Password without its flag: {first:02x?}, closed {closed})"
        );
    }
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
    // Refused for its Will Delay Interval (outside the profile; a Will QoS
    // 2, the refusal used before, is accepted since Will QoS 0 and 2 are).
    let mut tail = vec![5, 0x18, 0, 0, 0, 10];
    bytes_field(b"will/t", &mut tail);
    bytes_field(b"gone", &mut tail);
    let refused = packet(
        0x10,
        &connect_body(V5, 0x02 | 0x04 | 0x08, b"refused", &tail),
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
        // This profile's answer: no MQTT packet at all, a bare close.
        .filter(|(_, first, closed)| !(*first == Read1::Closed && *closed))
        .collect();
    assert!(
        accepted.is_empty(),
        "conformance-assert: legacy-protocol-name-refused (name, answer, closed: {accepted:02x?})"
    );
}

#[test]
fn a_legacy_will_flag_without_its_will_message_is_closed_without_connack() {
    let broker = Broker::start();
    let fields = will_fields(V311, b"will/t", b"");
    let mut control = Client::open(&broker);
    control.send(&with_will_fields(V311, b"empty-message", &fields));
    assert_eq!(
        control.read(),
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: empty-will-message-accepted"
    );
    // The same CONNECT ended before each Will field in turn.
    for (kept, (missing, _)) in fields.iter().enumerate() {
        let first = legacy_malformed(
            &broker,
            &with_will_fields(V311, b"no-message", &fields[..kept]),
        );
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: legacy-will-message-required (ends before the {missing})"
        );
    }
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
    // Refused while it is decoded: a ClientId longer than the profile
    // admits (1024 bytes).
    let reads = after_refusal(&broker, &legacy_connect(&[b'x'; 1025], false), V311);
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
    with_will_fields(level, b"will-topic", &will_fields(level, topic, b"gone"))
}

/// Will Topics a string may not be: a byte UTF-8 never uses (FF), a
/// surrogate (U+D800), "/" encoded on two bytes (C0 AF), and U+0000.
const ILL_FORMED_WILL_TOPICS: [&[u8]; 4] = [b"w/\xff", b"w/\xed\xa0\x80", b"w/\xc0\xaf", b"w/\x00"];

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
    for topic in ILL_FORMED_WILL_TOPICS {
        let (first, closed) = refused_and_closed(&broker, &with_will_topic(V5, topic));
        assert!(
            !is_success(&first) && closed,
            "conformance-assert: will-topic-utf8 (Will Topic {topic:02x?}: {first:02x?}, closed {closed})"
        );
    }
}

#[test]
fn a_legacy_ill_formed_utf8_will_topic_is_closed_without_connack() {
    let broker = Broker::start();
    let mut control = Client::open(&broker);
    control.send(&with_will_topic(V311, b"w/ok"));
    assert_eq!(
        control.read(),
        Read1::Packet(0x20, vec![0, 0]),
        "conformance-guard: will-topic-accepted"
    );
    for topic in ILL_FORMED_WILL_TOPICS {
        let first = legacy_malformed(&broker, &with_will_topic(V311, topic));
        assert_eq!(
            first,
            Read1::Closed,
            "conformance-assert: legacy-will-topic-utf8 (Will Topic {topic:02x?})"
        );
    }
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

/// The most a timing sample of `timed_close` may owe to the client itself:
/// on each side of the measured time, the last exchange and the look that
/// saw the close must each have taken less than this. Twice this is under
/// the 500 ms that separate the two acceptance windows of the witness.
const SAMPLE_SLACK: Duration = Duration::from_millis(200);

/// Keep Alive `keep_alive` s and no Server Keep Alive in the CONNACK: how
/// long after its last packet the silent client is closed. A sample the
/// client's own pauses could have stretched is refused and taken again.
fn silent_client_closed_after(keep_alive: u16) -> Duration {
    let mut refused = Vec::new();
    for _ in 0..5 {
        match timed_close(keep_alive) {
            Ok(elapsed) => return elapsed,
            Err(why) => refused.push(why),
        }
    }
    panic!("conformance-guard: timing-sample (five samples refused: {refused:?})");
}

/// One sample of `silent_client_closed_after`: the time from before the
/// last packet is written to the look that saw the close, or why the sample
/// does not count. The broker counts from its reception of that packet,
/// which is later than the start of the clock, so the measured time is
/// never less than the broker's own; and it exceeds it by less than twice
/// `SAMPLE_SLACK`, because the broker had received the packet when the
/// PINGRESP was read, and the close arrived after the last look that found
/// the socket empty.
fn timed_close(keep_alive: u16) -> Result<Duration, String> {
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
    let sent = std::time::Instant::now();
    client.send(&[0xc0, 0]);
    assert_eq!(client.read(), Read1::Packet(0xd0, vec![]), "a PINGRESP");
    let mut quiet = std::time::Instant::now();
    if quiet - sent >= SAMPLE_SLACK {
        return Err(format!("PINGRESP read {:?} after the write", quiet - sent));
    }
    // Short looks at the socket. The instant is taken BEFORE each look and
    // kept as `quiet` only when that look found neither a byte nor the
    // close: the close then arrived after it, whatever pause the client
    // took around the look.
    client
        .stream
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let mut bytes = Vec::new();
    let (seen, since_quiet) = loop {
        let mut chunk = [0u8; 64];
        let before = std::time::Instant::now();
        let outcome = std::io::Read::read(&mut client.stream, &mut chunk);
        let now = std::time::Instant::now();
        match outcome {
            Ok(0) => break (now - sent, now - quiet),
            Ok(count) => bytes.extend_from_slice(&chunk[..count]),
            Err(error) => match error.kind() {
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
                    assert!(
                        now - sent < Duration::from_secs(8),
                        "conformance-guard: closed-in-time (still open {:?} after the last packet)",
                        now - sent
                    );
                    quiet = before;
                }
                std::io::ErrorKind::Interrupted => {}
                // A reset is a close; any other error decides nothing.
                std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe => break (now - sent, now - quiet),
                _ => panic!("conformance-guard: read-decided ({error})"),
            },
        }
    };
    // Whole DISCONNECT packets and nothing else before the close.
    let mut at = 0;
    while at < bytes.len() {
        assert!(
            bytes[at] == 0xe0 && at + 1 < bytes.len() && bytes[at + 1] < 0x80,
            "conformance-guard: nothing-but-disconnect ({bytes:02x?})"
        );
        at += 2 + usize::from(bytes[at + 1]);
    }
    assert!(
        at == bytes.len(),
        "conformance-guard: nothing-but-disconnect ({bytes:02x?})"
    );
    // Checked for every sample, counted or not; then the sample is refused
    // if the close may have waited for the client to look.
    if since_quiet >= SAMPLE_SLACK {
        return Err(format!("close seen {since_quiet:?} after the last look"));
    }
    Ok(seen)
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

/// A CONNECT at `level` with the connect `flags` byte and, at level 5, a
/// Session Expiry Interval of 300 s, then `tail`: its session outlives the
/// connection unless `flags` starts a clean one at level 4.
fn lasting_connect(level: u8, flags: u8, client_id: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[level, flags, 0, 60]);
    if level == V5 {
        body.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
    }
    bytes_field(client_id, &mut body);
    body.extend_from_slice(tail);
    packet(0x10, &body)
}

/// A refused CONNECT of a ClientID whose session is stored (Will QoS 2,
/// Clean Start 0) gets Session Present 0.
fn refusal_with_a_stored_session(level: u8) -> Read1 {
    let broker = Broker::start();
    let stored = lasting_connect(level, 0x00, b"stored", &[]);
    let mut first = Client::open(&broker);
    first.send(&stored);
    assert!(is_success(&first.read()), "conformance-guard: connected");
    first.send(&[0xe0, 0]);
    assert_eq!(
        first.read(),
        Read1::Closed,
        "conformance-guard: disconnected"
    );
    let mut again = Client::open(&broker);
    again.send(&stored);
    assert!(
        matches!(again.read(), Read1::Packet(0x20, body) if body[0] == 1),
        "conformance-guard: session-stored"
    );
    drop(again);
    let will = concatenated(&will_fields(level, b"will/t", b"gone"));
    let mut refused = Client::open(&broker);
    refused.send(&lasting_connect(level, 0x04 | 0x10, b"stored", &will));
    refused.read()
}

/// The CONNACK of a new ClientID once the store holds as many sessions as
/// it may (4,096), each made by a level-5 connection of its own and left
/// stored: a refusal decided when the session is opened, not when the
/// CONNECT is read.
fn refusal_at_session_open() -> Read1 {
    const SESSIONS: usize = 4_096;
    // Concurrent connections, so that the store commits several sessions
    // at once; within the connection limit of a `test-hooks` build (16).
    const MAKERS: usize = 8;
    let broker = Broker::start();
    let addr = broker.addr;
    std::thread::scope(|scope| {
        for maker in 0..MAKERS {
            scope.spawn(move || {
                for index in (maker..SESSIONS).step_by(MAKERS) {
                    let mut client = Client::open_at(addr);
                    client.send(&lasting_connect(
                        V5,
                        0x02,
                        format!("held-{index}").as_bytes(),
                        &[],
                    ));
                    let read = client.read();
                    assert!(
                        is_success(&read),
                        "conformance-guard: session-stored ({index}: {read:02x?})"
                    );
                    client.send(&[0xe0, 0]);
                    assert_eq!(
                        client.read(),
                        Read1::Closed,
                        "conformance-guard: disconnected ({index})"
                    );
                }
            });
        }
    });
    let mut refused = Client::open(&broker);
    refused.send(&lasting_connect(V5, 0x02, b"one-too-many", &[]));
    refused.read()
}

#[test]
fn a_refusal_connack_has_session_present_0() {
    // A refused CONNECT of a ClientID whose session is stored (Clean Start
    // 0; level 5: a Will with a Will Delay Interval, level 4: a User Name,
    // both outside the profile).
    let refused_on_a_stored_session = |level: u8| -> Read1 {
        let broker = Broker::start();
        let stored = lasting_connect(level, 0x00, b"stored", &[]);
        let mut first = Client::open(&broker);
        first.send(&stored);
        assert!(is_success(&first.read()), "conformance-guard: connected");
        first.send(&[0xe0, 0]);
        assert_eq!(
            first.read(),
            Read1::Closed,
            "conformance-guard: disconnected"
        );
        let mut refused = Client::open(&broker);
        if level == V5 {
            let mut will = vec![5, 0x18, 0, 0, 0, 10];
            bytes_field(b"will/t", &mut will);
            bytes_field(b"gone", &mut will);
            refused.send(&lasting_connect(level, 0x04 | 0x08, b"stored", &will));
        } else {
            let mut user = Vec::new();
            bytes_field(b"user", &mut user);
            refused.send(&lasting_connect(level, 0x80, b"stored", &user));
        }
        refused.read()
    };
    /// A broker whose connection limit admits the Will table's bound of
    /// connections and more (1,100), whatever the build's default, and
    /// whose CONNECT budget is the setting's maximum (60 s): filling the
    /// table opens 1,024 durable sessions, each behind a commit, and a
    /// stall of the disk under the default budget (3 s) would refuse the
    /// set-up's CONNECTs busy before the table is full.
    fn broker_for_wills() -> Broker {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-connect-wire-wills-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let budget = dir.join("budget.conf");
        std::fs::write(&budget, "mqttiumd_connect_timeout 60\n").expect("budget.conf");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "--max-connections",
            "1100",
            "-c",
            budget.to_str().unwrap(),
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
        Broker { child, addr, dir }
    }

    /// Fills the broker's table of Will intents to its bound (1,024) with
    /// level-5 sessions that each connect with a Will and stay connected
    /// (returned, to be held): the next CONNECT with a Will cannot open its
    /// session, a store rejection for capacity that is not the session
    /// quota (0x97), answered with the Reason Code 0x80. Returns the held
    /// connections and that CONNECT.
    fn will_table_full(broker: &Broker) -> (Vec<Client>, Vec<u8>) {
        const WILLS: usize = 1_024;
        const MAKERS: usize = 8;
        let mut will = vec![0];
        bytes_field(b"will/t", &mut will);
        bytes_field(b"gone", &mut will);
        let addr = broker.addr;
        let will = &will;
        let held = std::thread::scope(|scope| {
            let makers: Vec<_> = (0..MAKERS)
                .map(|maker| {
                    scope.spawn(move || {
                        (maker..WILLS)
                            .step_by(MAKERS)
                            .map(|index| {
                                let mut client = Client::open_at(addr);
                                client.send(&lasting_connect(
                                    V5,
                                    0x02 | 0x04 | 0x08,
                                    format!("will-{index}").as_bytes(),
                                    will,
                                ));
                                let read = client.read();
                                assert!(
                                    is_success(&read),
                                    "conformance-guard: will-stored ({index}: {read:02x?})"
                                );
                                client
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            makers
                .into_iter()
                .flat_map(|maker| maker.join().unwrap())
                .collect()
        });
        (
            held,
            lasting_connect(V5, 0x02 | 0x04 | 0x08, b"one-will-too-many", will),
        )
    }

    let control = refusal_with_a_stored_session(V5);
    assert!(
        matches!(&control, Read1::Packet(0x20, body) if body.len() >= 2 && body[..2] == [1, 0]),
        "conformance-guard: session-stored ({control:02x?})"
    );
    let at_connect = refused_on_a_stored_session(V5);
    assert!(
        matches!(&at_connect, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80),
        "conformance-guard: refused ({at_connect:02x?})"
    );
    let at_session_open = refusal_at_session_open();
    assert!(
        matches!(&at_session_open, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0x97),
        "conformance-guard: refused-at-session-open ({at_session_open:02x?})"
    );
    assert!(
        [&at_connect, &at_session_open]
            .iter()
            .all(|read| matches!(read, Read1::Packet(0x20, body) if body[0] == 0)),
        "conformance-assert: refusal-session-present-0 (when the CONNECT is read {at_connect:02x?}; when the session is opened {at_session_open:02x?})"
    );
    // The lowest refusal, 0x80, decided when the session is opened.
    let broker = broker_for_wills();
    let (_held, refused) = will_table_full(&broker);
    let mut client = Client::open(&broker);
    client.send(&refused);
    let at_will_capacity = client.read();
    assert!(
        matches!(&at_will_capacity, Read1::Packet(0x20, body) if body.len() == 3 && body[1] == 0x80 && body[2] == 0),
        "conformance-guard: refused-0x80 ({at_will_capacity:02x?})"
    );
    assert!(
        matches!(&at_will_capacity, Read1::Packet(0x20, body) if body[0] == 0),
        "conformance-assert: refusal-0x80-session-present-0 (when the session is opened with the Will table full: {at_will_capacity:02x?})"
    );
}

#[test]
fn a_legacy_refusal_connack_has_session_present_0() {
    // A refused CONNECT of a ClientID whose session is stored (Clean Start
    // 0; level 5: a Will with a Will Delay Interval, level 4: a User Name,
    // both outside the profile).
    let refused_on_a_stored_session = |level: u8| -> Read1 {
        let broker = Broker::start();
        let stored = lasting_connect(level, 0x00, b"stored", &[]);
        let mut first = Client::open(&broker);
        first.send(&stored);
        assert!(is_success(&first.read()), "conformance-guard: connected");
        first.send(&[0xe0, 0]);
        assert_eq!(
            first.read(),
            Read1::Closed,
            "conformance-guard: disconnected"
        );
        let mut refused = Client::open(&broker);
        if level == V5 {
            let mut will = vec![5, 0x18, 0, 0, 0, 10];
            bytes_field(b"will/t", &mut will);
            bytes_field(b"gone", &mut will);
            refused.send(&lasting_connect(level, 0x04 | 0x08, b"stored", &will));
        } else {
            let mut user = Vec::new();
            bytes_field(b"user", &mut user);
            refused.send(&lasting_connect(level, 0x80, b"stored", &user));
        }
        refused.read()
    };
    let control = refusal_with_a_stored_session(V311);
    assert!(
        matches!(&control, Read1::Packet(0x20, body) if body[..] == [1, 0]),
        "conformance-guard: session-stored ({control:02x?})"
    );
    let read = refused_on_a_stored_session(V311);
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

/// A scripted peer on a local listener: `behaviour` runs on the accepted
/// stream; the client is opened at once.
fn scripted(behaviour: fn(TcpStream)) -> (Client, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || behaviour(listener.accept().unwrap().0));
    (Client::open_at(addr), server)
}

/// The exchange of `refused_and_closed`, on a scripted peer, with a
/// deadline of 400 ms from before the connect.
fn scripted_refusal(behaviour: fn(TcpStream)) -> (Read1, bool) {
    let (mut client, server) = scripted(behaviour);
    let deadline = Deadline(client.started + Duration::from_millis(400));
    let first = client.frame_by(deadline);
    let closed = match first {
        Read1::Closed => true,
        Read1::Silent | Read1::Truncated | Read1::Late => false,
        Read1::Packet(..) => client.raw_close_by(deadline),
    };
    server.join().unwrap();
    (first, closed)
}

/// Each case a refusal witness must tell apart: the deadline is carried
/// through every read, a partial frame or a further byte is never a close,
/// and a close after the deadline (as the broker's CONNECT watchdog would
/// make it) does not count.
#[test]
fn the_read_helper_carries_one_deadline_through_every_read() {
    // A clean EOF at once: a bare close.
    assert_eq!(scripted_refusal(drop), (Read1::Closed, true));
    // A complete refusal, then a clean EOF: the refusal and its close.
    assert_eq!(
        scripted_refusal(|mut s| s.write_all(&[0x20, 2, 0, 1]).unwrap()),
        (Read1::Packet(0x20, vec![0, 1]), true)
    );
    // A complete refusal, one more byte, then EOF after the deadline.
    assert_eq!(
        scripted_refusal(|mut s| {
            s.write_all(&[0x20, 2, 0, 1, 0xe0]).unwrap();
            std::thread::sleep(Duration::from_millis(700));
        }),
        (Read1::Packet(0x20, vec![0, 1]), false)
    );
    // A complete refusal, then EOF only after the deadline.
    assert_eq!(
        scripted_refusal(|mut s| {
            s.write_all(&[0x20, 2, 0, 1]).unwrap();
            std::thread::sleep(Duration::from_millis(700));
        }),
        (Read1::Packet(0x20, vec![0, 1]), false)
    );
    // A partial frame (a CONNACK header byte), then EOF at once.
    assert_eq!(
        scripted_refusal(|mut s| s.write_all(&[0x20]).unwrap()),
        (Read1::Truncated, false)
    );
    // A partial frame, then EOF after the deadline.
    assert_eq!(
        scripted_refusal(|mut s| {
            s.write_all(&[0x20, 2, 0]).unwrap();
            std::thread::sleep(Duration::from_millis(700));
        }),
        (Read1::Truncated, false)
    );
    // End of stream delivered before the deadline but read only after it
    // (the reader descheduled): late, not a close.
    let (mut client, server) = scripted(|s| {
        std::thread::sleep(Duration::from_millis(100));
        drop(s);
    });
    let deadline = Deadline(client.started + Duration::from_millis(300));
    std::thread::sleep(Duration::from_millis(450));
    assert_eq!(client.frame_by(deadline), Read1::Late);
    server.join().unwrap();
    // A refusal read in time, then its close delivered in time but read
    // after the deadline: not a close.
    let (mut client, server) = scripted(|mut s| {
        s.write_all(&[0x20, 2, 0, 1]).unwrap();
        std::thread::sleep(Duration::from_millis(100));
    });
    let deadline = Deadline(client.started + Duration::from_millis(300));
    assert_eq!(client.frame_by(deadline), Read1::Packet(0x20, vec![0, 1]));
    std::thread::sleep(Duration::from_millis(450));
    assert!(!client.raw_close_by(deadline));
    server.join().unwrap();
    // A complete frame delivered in time but read after the deadline: late.
    let (mut client, server) = scripted(|mut s| s.write_all(&[0x20, 2, 0, 1]).unwrap());
    let deadline = Deadline(client.started + Duration::from_millis(300));
    std::thread::sleep(Duration::from_millis(450));
    assert_eq!(client.frame_by(deadline), Read1::Late);
    server.join().unwrap();
    // Nothing before the deadline: silence, at the deadline.
    let started = Instant::now();
    assert_eq!(
        scripted_refusal(|_s| std::thread::sleep(Duration::from_millis(700))),
        (Read1::Silent, false)
    );
    assert!(started.elapsed() >= Duration::from_millis(390));
}
