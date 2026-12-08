//! The end of a connection on the mTLS listener, read on the wire by a
//! strict TLS client (rustls): an orderly MQTT close ends with the broker's
//! close_notify alert and then the end of the TCP stream (RFC 8446 §6.1), so
//! the client sees a clean close, not an unexpected end of stream.
//!
//! A real executable with its TLS listener and credentials made by the
//! repository's demonstration PKI (`preview/demo-pki.py`, which runs
//! `openssl`).
#![cfg(target_os = "linux")]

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
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-tls-close-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let pki = dir.join("pki");
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../preview/demo-pki.py");
        let made = Command::new("python3")
            .arg(&script)
            .arg(&pki)
            .stdout(Stdio::null())
            .status()
            .expect("python3 runs the demonstration PKI");
        assert!(made.success(), "credentials made");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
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

    /// A client with the dashboard's certificate, past its handshake.
    fn client(&self) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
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
            std::fs::read(pki.join("dashboard.key")).unwrap(),
        ))
        .unwrap()
        .unwrap();
        let config =
            rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13])
                .with_root_certificates(roots)
                .with_client_auth_cert(certs("dashboard.crt"), key)
                .unwrap();
        let connection =
            rustls::ClientConnection::new(Arc::new(config), "127.0.0.1".try_into().unwrap())
                .unwrap();
        let socket = TcpStream::connect(self.addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut client = rustls::StreamOwned::new(connection, socket);
        while client.conn.is_handshaking() {
            client.conn.complete_io(&mut client.sock).unwrap();
        }
        client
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
