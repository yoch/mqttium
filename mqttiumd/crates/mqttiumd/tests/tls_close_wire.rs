//! The end of a connection on the mTLS listener, read on the wire by a
//! strict TLS client (rustls): an orderly MQTT close ends with the broker's
//! close_notify alert and then the end of the TCP stream (RFC 8446 §6.1), so
//! the client sees a clean close, not an unexpected end of stream.
//!
//! A real executable with its TLS listener and credentials made by the
//! repository's demonstration PKI (`tests/pki/demo-pki.py`, which runs
//! `openssl`).
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;
#[path = "support/recorded.rs"]
mod recorded;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start() -> Self {
        Self::start_with("")
    }

    /// `start`, with `conf` (lines of a configuration file, if any)
    /// given with `-c`.
    fn start_with(conf: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-tls-close-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let pki = dir.join("pki");
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pki/demo-pki.py");
        let made = Command::new("python3")
            .arg(&script)
            .arg(&pki)
            .stdout(Stdio::null())
            .status()
            .expect("python3 runs the demonstration PKI");
        assert!(made.success(), "credentials made");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        if !conf.is_empty() {
            let file = dir.join("bounds.conf");
            std::fs::write(&file, conf).expect("configuration file");
            command.arg("-c").arg(file);
        }
        command.args([
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "--tls-cert",
            pki.join("server.crt").to_str().unwrap(),
            "--tls-key",
            pki.join("server.key").to_str().unwrap(),
            "--client-ca",
            pki.join("ca.crt").to_str().unwrap(),
            "--identities",
            pki.join("identities.json").to_str().unwrap(),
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
        let end = std::time::Instant::now() + limit;
        loop {
            let closed = self.closed();
            if closed.len() >= count {
                return closed[count - 1].clone();
            }
            assert!(
                std::time::Instant::now() < end,
                "no close {count} within {limit:?}: {closed:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A client with the dashboard's certificate, past its handshake.
    fn client(&self) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
        let socket = TcpStream::connect(self.addr).unwrap();
        self.client_on("dashboard", socket)
    }

    /// A client with the certificate `name`, past its handshake on
    /// `socket`, connected to the broker.
    fn client_on(
        &self,
        name: &str,
        socket: TcpStream,
    ) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut client = rustls::StreamOwned::new(self.connection(name), socket);
        while client.conn.is_handshaking() {
            client.conn.complete_io(&mut client.sock).unwrap();
        }
        client
    }

    /// A TLS 1.3 client connection with the certificate `name`, before its
    /// handshake.
    fn connection(&self, name: &str) -> rustls::ClientConnection {
        let pki = self.dir.join("pki");
        let certs = |name: &str| {
            rustls_pemfile::certs(&mut std::io::Cursor::new(
                std::fs::read(pki.join(name)).unwrap(),
            ))
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        };
        let mut roots = rustls::RootCertStore::empty();
        for certificate in certs("ca.crt") {
            roots.add(certificate).unwrap();
        }
        let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
            std::fs::read(pki.join(format!("{name}.key"))).unwrap(),
        ))
        .unwrap()
        .unwrap();
        let config =
            rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
                .with_root_certificates(roots)
                .with_client_auth_cert(certs(&format!("{name}.crt")), key)
                .unwrap();
        rustls::ClientConnection::new(Arc::new(config), "127.0.0.1".try_into().unwrap()).unwrap()
    }

    /// Stops the whole process (`-STOP`) or continues it (`-CONT`).
    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(status.success(), "kill {name}");
    }

    /// Waits until every thread of the broker is stopped (state `T` in
    /// `/proc/<pid>/task/<tid>/stat`): `kill` returns once the stop is
    /// sent, and the threads stop only once one of them runs to take it.
    fn wait_stopped(&self) {
        let tasks = format!("/proc/{}/task", self.child.id());
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let all = std::fs::read_dir(&tasks).expect("task list").all(|task| {
                let stat = std::fs::read_to_string(task.expect("task").path().join("stat"))
                    .unwrap_or_default();
                // `tid (name) state …`; the name may hold spaces and parentheses.
                stat.rsplit_once(") ")
                    .is_some_and(|(_, rest)| rest.starts_with('T'))
            });
            if all {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the broker did not stop"
            );
            std::thread::sleep(Duration::from_millis(1));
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

/// A packet whose remaining length is below 128.
fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first, u8::try_from(body.len()).unwrap()];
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
    body.push(1);
    packet(0x82, &body)
}

type Client = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

fn send(client: &mut Client, bytes: &[u8]) {
    client.write_all(bytes).unwrap();
    client.flush().unwrap();
}

/// One packet whose remaining length is below 128: its first byte and body.
fn read_packet(client: &mut Client) -> (u8, Vec<u8>) {
    let mut header = [0u8; 2];
    client.read_exact(&mut header).unwrap();
    assert!(header[1] < 0x80, "a short packet: {header:02x?}");
    let mut body = vec![0u8; usize::from(header[1])];
    client.read_exact(&mut body).unwrap();
    (header[0], body)
}

/// Whether `plaintext` is a sequence of whole MQTT packets whose last is
/// `last`.
fn whole_frames_then(plaintext: &[u8], last: &[u8]) -> bool {
    let mut at = 0;
    let mut start = 0;
    while at < plaintext.len() {
        start = at;
        let (mut length, mut shift) = (0usize, 0);
        loop {
            at += 1;
            let Some(&byte) = plaintext.get(at) else {
                return false;
            };
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte & 0x80 == 0 || shift > 21 {
                break;
            }
        }
        at += 1 + length;
    }
    at == plaintext.len() && plaintext[start..] == *last
}

/// What the client reads to the end of the stream: `Ok` with the plaintext
/// when the broker's close_notify came and then the end of the TCP stream,
/// in that order and nothing between them ("peer closed cleanly"); `Err`
/// when the stream ended without the alert ("unexpected EOF"), a record did
/// not decrypt, a byte followed the alert, or the stream did not end. The
/// records are given to the TLS state one at a time: given several at once,
/// it would discard what follows the alert unseen.
fn read_to_clean_end(client: &mut Client) -> Result<Vec<u8>, String> {
    let tls = &mut client.conn;
    let mut plaintext = Vec::new();
    let first = tls.process_new_packets().map_err(|e| format!("{e:?}"))?;
    if first.peer_has_closed() {
        return Err("the alert was read before the record-wise reading".into());
    }
    let mut pending = vec![0u8; first.plaintext_bytes_to_read()];
    tls.reader().read_exact(&mut pending).unwrap();
    plaintext.extend_from_slice(&pending);
    let mut raw = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        while raw.len() >= 5 {
            let length = 5 + usize::from(u16::from_be_bytes([raw[3], raw[4]]));
            if raw.len() < length {
                break;
            }
            let record: Vec<u8> = raw.drain(..length).collect();
            let mut slice = &record[..];
            while !slice.is_empty() {
                tls.read_tls(&mut slice).map_err(|e| format!("{e:?}"))?;
            }
            let state = tls
                .process_new_packets()
                .map_err(|e| format!("{e:?} after {plaintext:02x?}"))?;
            let mut more = vec![0u8; state.plaintext_bytes_to_read()];
            tls.reader().read_exact(&mut more).unwrap();
            plaintext.extend_from_slice(&more);
            if state.peer_has_closed() {
                if !raw.is_empty() {
                    return Err(format!("{raw:02x?} after the close_notify"));
                }
                return match client.sock.read(&mut chunk) {
                    Ok(0) => Ok(plaintext),
                    other => Err(format!("after the close_notify: {other:?}")),
                };
            }
        }
        match client.sock.read(&mut chunk) {
            Ok(0) => {
                return Err(format!(
                    "the end without close_notify after {plaintext:02x?} and {raw:02x?}"
                ));
            }
            Ok(count) => raw.extend_from_slice(&chunk[..count]),
            Err(error) => return Err(format!("{error:?} after {plaintext:02x?}")),
        }
    }
}

/// CONNECT, SUBSCRIBE and DISCONNECT, then the client ends its write side
/// as libmosquitto does after its DISCONNECT (`shutdown(SHUT_WR)`), or
/// keeps it open: either way the broker's close is clean.
#[test]
fn a_client_disconnect_ends_in_a_clean_tls_close() {
    let broker = Broker::start();
    for half_close in [true, true, true, true, false, false] {
        let mut client = broker.client();
        send(&mut client, &connect(b"dashboard"));
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        send(&mut client, &subscribe(b"atelier/+/status"));
        let (first, _) = read_packet(&mut client);
        assert_eq!(first, 0x90, "SUBACK");
        send(&mut client, &[0xe0, 0]);
        if half_close {
            client.sock.shutdown(Shutdown::Write).unwrap();
        }
        assert_eq!(
            read_to_clean_end(&mut client),
            Ok(Vec::new()),
            "half-close {half_close}"
        );
    }
    for n in 1..=6 {
        assert_eq!(
            broker.nth_close(n, Duration::from_secs(5)),
            "client_disconnect"
        );
    }
}

/// The end of the client's stream with nothing owed to it, between packets
/// or inside one, with or without its own alert: the broker closes at once
/// with close_notify then the end of the stream, and records the end as
/// before (`tls_eof`, `tls_close_notify`, `truncated_packet`).
#[test]
fn a_bare_end_is_answered_promptly_with_close_notify() {
    let broker = Broker::start();
    for (n, (bytes, alert, code)) in [
        (&[][..], false, "tls_eof"),
        (&[][..], true, "tls_close_notify"),
        (&[0x30, 5, 0][..], false, "truncated_packet"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut client = broker.client();
        send(&mut client, &connect(b"dashboard"));
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        if !bytes.is_empty() {
            send(&mut client, bytes);
        }
        let started = std::time::Instant::now();
        if alert {
            client.conn.send_close_notify();
            while client.conn.wants_write() {
                client.conn.write_tls(&mut client.sock).unwrap();
            }
        } else {
            client.sock.shutdown(Shutdown::Write).unwrap();
        }
        assert_eq!(read_to_clean_end(&mut client), Ok(Vec::new()), "{code}");
        let took = started.elapsed();
        assert!(
            took < Duration::from_millis(200),
            "{code}: closed after {took:?}"
        );
        assert_eq!(broker.nth_close(n + 1, Duration::from_secs(5)), code);
    }
}

/// A header the broker refuses, then the end of the client's stream at
/// once: the broker's DISCONNECT 0x81, close_notify, then the end; the
/// close keeps the refusal's code.
#[test]
fn a_refused_header_then_the_end_is_answered_with_disconnect_then_close_notify() {
    let broker = Broker::start();
    for n in 1..=4 {
        let mut client = broker.client();
        send(&mut client, &connect(b"dashboard"));
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        send(&mut client, &[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff]);
        client.sock.shutdown(Shutdown::Write).unwrap();
        assert_eq!(
            read_to_clean_end(&mut client),
            Ok(vec![0xe0, 2, 0x81, 0]),
            "attempt {n}"
        );
        assert_eq!(
            broker.nth_close(n, Duration::from_secs(5)),
            "malformed_header"
        );
    }
}

/// A subscriber that reads nothing while publications are queued for it,
/// then sends a header the broker refuses and ends its stream: the
/// connection is closed within the existing bounds, and no close_notify
/// follows a stream the broker could not write whole. The socket may still
/// take each frame owed whole, the last of them after its write deadline
/// (a write the transport accepts whole is complete, whatever the clock
/// reads): the stream then ends cleanly, after whole frames and the refusal.
#[test]
fn a_client_that_ends_and_reads_nothing_is_closed_within_the_bounds_without_close_notify() {
    const BOUND: Duration = Duration::from_secs(3);
    let broker = Broker::start();
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.connect(&broker.addr.into()).unwrap();
    let mut subscriber = broker.client_on("dashboard", socket.into());
    subscriber
        .sock
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    send(&mut subscriber, &connect(b"dashboard"));
    let (first, _) = read_packet(&mut subscriber);
    assert_eq!(first, 0x20, "CONNACK");
    send(&mut subscriber, &subscribe(b"atelier/+"));
    let (first, body) = read_packet(&mut subscriber);
    assert_eq!((first, body.last()), (0x90, Some(&1)), "SUBACK");
    let opened = recorded::recorded("the connections", || {
        Some(broker.opened()).filter(|opened| !opened.is_empty())
    });
    assert_eq!(opened.len(), 1, "set-up: one connection");
    let slow = opened[0].clone();
    let socket = TcpStream::connect(broker.addr).unwrap();
    let mut publisher = broker.client_on("sensor", socket);
    send(&mut publisher, &connect(b"capteur-1"));
    let (first, _) = read_packet(&mut publisher);
    assert_eq!(first, 0x20, "CONNACK of the publisher");
    // Far beyond the socket buffers of both ends and the lane.
    let mut body = Vec::new();
    bytes_field(b"atelier/capteur-1", &mut body);
    body.push(0);
    body.extend_from_slice(&[0x55u8; 16 * 1024]);
    let mut publication = vec![0x30];
    let mut length = body.len();
    while length >= 128 {
        publication.push((length % 128) as u8 | 0x80);
        length /= 128;
    }
    publication.push(length as u8);
    publication.extend_from_slice(&body);
    for _ in 0..512 {
        send(&mut publisher, &publication);
    }
    send(&mut subscriber, &[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff]);
    let ended = std::time::Instant::now();
    subscriber.sock.shutdown(Shutdown::Write).unwrap();
    // The subscriber's own close, not that of another connection.
    let code = broker.close_of(&slow, BOUND + Duration::from_secs(2));
    let took = ended.elapsed();
    assert!(took < BOUND, "closed after {took:?} ({code})");
    // Its end of stream or its reset, within the same bound, and no
    // close_notify before it: a read that times out is no end.
    subscriber
        .sock
        .set_read_timeout(Some(
            BOUND
                .saturating_sub(ended.elapsed())
                .max(Duration::from_millis(1)),
        ))
        .unwrap();
    let end = read_to_clean_end(&mut subscriber);
    let took = ended.elapsed();
    match &end {
        Err(reason) if reason.starts_with("the end without close_notify") => {}
        Err(reason) if reason.starts_with("Os {") && reason.contains("ConnectionReset") => {}
        Ok(plaintext) if whole_frames_then(plaintext, &[0xe0, 2, 0x81, 0]) => {}
        other => panic!("no cut end of stream within the bound: {other:?} ({code})"),
    }
    assert!(took < BOUND, "stream ended after {took:?} ({code})");
}

/// A header the broker refuses (MQTT 5 Malformed Packet, 0x81) and a
/// session taken over by a second connection (0x8E): the broker's
/// DISCONNECT, then close_notify, then the end of the stream.
#[test]
fn a_server_disconnect_is_followed_by_close_notify_then_the_end() {
    let broker = Broker::start();
    let connected = || {
        let mut client = broker.client();
        send(&mut client, &connect(b"dashboard"));
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        client
    };
    let mut client = connected();
    send(&mut client, &[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff]);
    let rest = read_to_clean_end(&mut client).expect("a clean close after a refused header");
    assert_eq!(rest.get(..3), Some(&[0xe0, 2, 0x81][..]), "{rest:02x?}");
    let mut old = connected();
    let _new = connected();
    let rest = read_to_clean_end(&mut old).expect("a clean close after a take-over");
    assert_eq!(rest.get(..3), Some(&[0xe0, 2, 0x8e][..]), "{rest:02x?}");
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

/// The client's last handshake flight, sent in time while the broker is
/// stopped past the handshake bound (2 s), is read when the broker
/// continues and completes the handshake: the bound is judged after what
/// the peer sent has been read, not before. The flight is written only
/// once every thread of the broker is stopped, so it cannot be read
/// before the stall; the stall lasts past the bound from that instant.
/// The CONNECT deadline is set to 30 s, so that a late continue does not
/// reach it: only the handshake bound is passed.
#[test]
fn a_handshake_flight_sent_during_a_broker_stall_completes_the_handshake() {
    const HANDSHAKE_BOUND: Duration = Duration::from_secs(2);
    let broker = Broker::start_with(&format!(
        "allow_anonymous false\nmqttiumd_tls_handshake_timeout {}\nmqttiumd_connect_timeout 30\n",
        HANDSHAKE_BOUND.as_secs()
    ));
    let mut socket = TcpStream::connect(broker.addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut connection = broker.connection("dashboard");
    // ClientHello out, the server's flight in, until the client owes its
    // own flight (Certificate, CertificateVerify, Finished).
    while connection.wants_write() {
        connection.write_tls(&mut socket).unwrap();
    }
    for _ in 0..64 {
        let read = connection.read_tls(&mut socket).unwrap();
        assert!(
            read > 0,
            "closed before the client's flight: {:?}",
            broker.closed()
        );
        connection.process_new_packets().unwrap();
        if connection.wants_write() {
            break;
        }
    }
    assert!(connection.wants_write(), "the client owes no flight");
    broker.signal("-STOP");
    broker.wait_stopped();
    let stopped = std::time::Instant::now();
    while connection.wants_write() {
        connection.write_tls(&mut socket).unwrap();
    }
    // Past the handshake bound, counted from the stop.
    std::thread::sleep(HANDSHAKE_BOUND + Duration::from_millis(400));
    assert!(stopped.elapsed() > HANDSHAKE_BOUND);
    broker.signal("-CONT");
    let mut client = rustls::StreamOwned::new(connection, socket);
    send(&mut client, &connect(b"dashboard"));
    let (first, body) = read_packet(&mut client);
    assert!(
        first == 0x20 && body.get(1) == Some(&0),
        "CONNACK {first:02x} {body:02x?}, closes {:?}",
        broker.closed()
    );
}
