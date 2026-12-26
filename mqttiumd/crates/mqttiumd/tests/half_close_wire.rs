//! The end of a plain TCP connection whose client ends its write side, read
//! on the wire in both serving modes (reactor threads, and the single-owner
//! mode `--io-threads 0`): the broker still writes what it owes, closes
//! promptly when it owes nothing, records the same close code as before,
//! and a client that ends its stream and reads nothing holds the
//! connection no longer than the existing bounds.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;
#[path = "support/recorded.rs"]
mod recorded;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [
    &["--io-threads", "2"],
    &["--io-threads", "0", "--delivery-shards", "0"],
];

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(mode: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-half-close-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args(mode).args([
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

    /// A client past its CONNACK, MQTT 5, with the client identifier `id`.
    fn connected(&self, id: &[u8]) -> TcpStream {
        let mut client = TcpStream::connect(self.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.write_all(&connect(id)).unwrap();
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        client
    }

    /// The close codes recorded so far, in order.
    fn closed(&self) -> Vec<String> {
        journal::journal_file_text(self.dir.join("events.jsonl"))
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == "connection_closed")
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    /// The connections opened so far, in order.
    fn opened(&self) -> Vec<String> {
        self.events("connection_opened")
            .into_iter()
            .map(|event| event["connection"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    /// Waits for the close of `connection` and returns its code.
    fn close_of(&self, connection: &str, limit: Duration) -> String {
        let end = std::time::Instant::now() + limit;
        loop {
            if let Some(event) = self
                .events("connection_closed")
                .into_iter()
                .find(|event| event["connection"].as_str() == Some(connection))
            {
                return event["details"]["code"].as_str().unwrap_or("").to_owned();
            }
            assert!(
                std::time::Instant::now() < end,
                "no close of connection {connection} within {limit:?}: {:?}",
                self.closed()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The events of kind `kind` recorded so far, in order.
    fn events(&self, kind: &str) -> Vec<serde_json::Value> {
        journal::journal_file_text(self.dir.join("events.jsonl"))
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == kind)
            .collect()
    }

    /// Waits for the `count`th close and returns its code.
    fn nth_close(&self, count: usize, limit: Duration) -> String {
        let end = Instant::now() + limit;
        loop {
            let closed = self.closed();
            if closed.len() >= count {
                return closed[count - 1].clone();
            }
            assert!(
                Instant::now() < end,
                "no close {count} within {limit:?}: {closed:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bytes_field(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value);
}

/// A packet of any length.
fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut length = body.len();
    loop {
        let byte = (length % 128) as u8;
        length /= 128;
        out.push(if length > 0 { byte | 0x80 } else { byte });
        if length == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn connect(client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[5, 0x02]);
    body.extend_from_slice(&60u16.to_be_bytes());
    body.push(0);
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
}

fn subscribe(topic: &[u8]) -> Vec<u8> {
    let mut body = vec![0, 1, 0];
    bytes_field(topic, &mut body);
    body.push(0);
    packet(0x82, &body)
}

fn publish(topic: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.push(0);
    body.extend_from_slice(payload);
    packet(0x30, &body)
}

/// One packet whose remaining length is below 128: its first byte and body.
fn read_packet(client: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 2];
    client.read_exact(&mut header).unwrap();
    assert!(header[1] < 0x80, "a short packet: {header:02x?}");
    let mut body = vec![0u8; usize::from(header[1])];
    client.read_exact(&mut body).unwrap();
    (header[0], body)
}

/// What the client reads to the end of the stream, and when the end came.
fn read_to_end(client: &mut TcpStream) -> (Vec<u8>, Instant) {
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    (rest, Instant::now())
}

/// The client's DISCONNECT, then the end of its write side as libmosquitto
/// sends it (`shutdown(SHUT_WR)`), or no end: the broker closes, the client
/// reads the end of the stream, and the close is the client's.
#[test]
fn a_client_disconnect_then_its_end_closes_the_connection_as_a_client_disconnect() {
    for mode in MODES {
        let broker = Broker::start(mode);
        for (n, half_close) in [true, false].into_iter().enumerate() {
            let mut client = broker.connected(b"half-close");
            client.write_all(&[0xe0, 0]).unwrap();
            if half_close {
                client.shutdown(Shutdown::Write).unwrap();
            }
            let (rest, _) = read_to_end(&mut client);
            assert!(rest.is_empty(), "{mode:?}: {rest:02x?}");
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                "client_disconnect",
                "{mode:?}, half-close {half_close}"
            );
        }
    }
}

/// The end of the client's stream with nothing owed to it, between packets
/// or inside one: the broker closes at once, and records the end as before
/// (`eof`, `truncated_packet`).
#[test]
fn a_bare_end_closes_the_connection_promptly_with_its_code() {
    for mode in MODES {
        let broker = Broker::start(mode);
        for (n, (bytes, code)) in [(&[][..], "eof"), (&[0x30, 5, 0][..], "truncated_packet")]
            .into_iter()
            .enumerate()
        {
            let mut client = broker.connected(b"bare-end");
            client.write_all(bytes).unwrap();
            let started = Instant::now();
            client.shutdown(Shutdown::Write).unwrap();
            let (rest, at) = read_to_end(&mut client);
            assert!(rest.is_empty(), "{mode:?}: {rest:02x?}");
            let took = at - started;
            assert!(
                took < Duration::from_millis(200),
                "{mode:?}: closed after {took:?}"
            );
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                code,
                "{mode:?}"
            );
        }
    }
}

/// A header the broker refuses (MQTT 5 Malformed Packet), then the end of
/// the client's stream at once: the broker's DISCONNECT 0x81, then the end
/// of the stream; the close keeps the refusal's code.
#[test]
fn a_refused_header_then_the_end_is_answered_with_disconnect_then_the_end() {
    for mode in MODES {
        let broker = Broker::start(mode);
        for n in 0..4 {
            let mut client = broker.connected(b"refused");
            client
                .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
                .unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let (rest, _) = read_to_end(&mut client);
            assert_eq!(rest, [0xe0, 2, 0x81, 0], "{mode:?}, attempt {n}");
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                "malformed_header",
                "{mode:?}"
            );
        }
    }
}

/// A subscriber that reads nothing while publications are queued for it,
/// then sends a header the broker refuses and ends its stream: the broker
/// owes it a DISCONNECT it cannot write, and the connection is closed
/// within the existing bounds (the write budget of a frame, the closing
/// fallback), not held by the half-closed transport.
#[test]
fn a_client_that_ends_and_reads_nothing_is_closed_within_the_bounds() {
    const BOUND: Duration = Duration::from_secs(3);
    for mode in MODES {
        let broker = Broker::start(mode);
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        let mut subscriber: TcpStream = socket.into();
        subscriber
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        subscriber.write_all(&connect(b"slow")).unwrap();
        let (first, _) = read_packet(&mut subscriber);
        assert_eq!(first, 0x20, "{mode:?}: CONNACK");
        subscriber.write_all(&subscribe(b"flood")).unwrap();
        let (first, _) = read_packet(&mut subscriber);
        assert_eq!(first, 0x90, "{mode:?}: SUBACK");
        let opened = recorded::recorded("the connections", || {
            Some(broker.opened()).filter(|opened| !opened.is_empty())
        });
        assert_eq!(opened.len(), 1, "{mode:?}: set-up: one connection");
        let slow = opened[0].clone();
        let mut publisher = broker.connected(b"publisher");
        let payload = vec![0x55u8; 16 * 1024];
        // Far beyond the socket buffers of both ends and the lane.
        for _ in 0..512 {
            publisher.write_all(&publish(b"flood", &payload)).unwrap();
        }
        // The broker has read them all: until then the reply may still leave
        // behind the few that it has.
        publisher.write_all(&[0xc0, 0]).unwrap();
        assert_eq!(read_packet(&mut publisher).0, 0xd0, "{mode:?}: PINGRESP");
        subscriber
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        let ended = Instant::now();
        subscriber.shutdown(Shutdown::Write).unwrap();
        // The subscriber's own close, not that of another connection.
        let code = broker.close_of(&slow, BOUND + Duration::from_secs(2));
        let took = ended.elapsed();
        assert!(took < BOUND, "{mode:?}: closed after {took:?} ({code})");
        // Its end of stream or its reset, within the same bound: a read
        // that times out is no end.
        subscriber
            .set_read_timeout(Some(
                BOUND
                    .saturating_sub(ended.elapsed())
                    .max(Duration::from_millis(1)),
            ))
            .unwrap();
        let mut rest = Vec::new();
        match subscriber.read_to_end(&mut rest) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            Err(error) => panic!("{mode:?}: no end of stream within the bound: {error:?} ({code})"),
        }
        let took = ended.elapsed();
        assert!(
            took < BOUND,
            "{mode:?}: stream ended after {took:?} ({code})"
        );
        assert!(
            !rest.ends_with(&[0xe0, 2, 0x81, 0]),
            "{mode:?}: the reply left whole ({code})"
        );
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
