//! A PUBLISH the authorization policy denies, kept behind a publication
//! that waits for a slot of the window, then a normal DISCONNECT and the
//! end of the TLS stream: what reading these packets in order decides is
//! the refusal of the denied PUBLISH, as the ordinary reading decides it,
//! not the DISCONNECT behind it. On the mTLS listener of the executable,
//! at level 4, with the repository's demonstration PKI.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

const V311: u8 = 4;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-prefix-policy-wire-{}-{}",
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
        assert!(made.success(), "conformance-guard: credentials-made");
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

#[derive(Debug, PartialEq, Eq)]
enum Read1 {
    Packet(u8, Vec<u8>),
    /// The end of the TLS stream: the broker closed the connection.
    Closed,
    /// Neither a packet nor a close arrived within the bounded window.
    Silent,
}

/// A TLS client: `openssl s_client` with the certificate `name`, its
/// standard input and output carrying the MQTT bytes.
struct Client {
    child: Child,
    stdin: Option<ChildStdin>,
    bytes: Receiver<Vec<u8>>,
    buffer: Vec<u8>,
    ended: bool,
}

impl Client {
    fn open(broker: &Broker, name: &str) -> Self {
        let pki = broker.dir.join("pki");
        let mut child = Command::new("openssl")
            .args(["s_client", "-quiet", "-nocommands", "-tls1_3", "-connect"])
            .arg(broker.addr.to_string())
            .arg("-cert")
            .arg(pki.join(format!("{name}.crt")))
            .arg("-key")
            .arg(pki.join(format!("{name}.key")))
            .arg("-CAfile")
            .arg(pki.join("ca.crt"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn openssl s_client");
        let stdin = child.stdin.take();
        let mut stdout = child.stdout.take().expect("stdout");
        let (sender, bytes) = channel();
        std::thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            while let Ok(n) = stdout.read(&mut chunk) {
                if n == 0 || sender.send(chunk[..n].to_vec()).is_err() {
                    return;
                }
            }
        });
        Self {
            child,
            stdin,
            bytes,
            buffer: Vec::new(),
            ended: false,
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        if let Some(stdin) = self.stdin.as_mut() {
            let _ = stdin.write_all(bytes);
            let _ = stdin.flush();
        }
    }

    /// Waits until `n` bytes are buffered before `deadline`; `Ok(false)` at EOF,
    /// `Err(())` if the deadline elapses first.
    fn fill_until(&mut self, n: usize, deadline: std::time::Instant) -> Result<bool, ()> {
        while self.buffer.len() < n {
            if self.ended {
                return Ok(false);
            }
            let Some(left) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return Err(());
            };
            match self.bytes.recv_timeout(left) {
                Ok(chunk) => self.buffer.extend_from_slice(&chunk),
                Err(RecvTimeoutError::Disconnected) => self.ended = true,
                Err(RecvTimeoutError::Timeout) => return Err(()),
            }
        }
        Ok(true)
    }

    fn read_within(&mut self, limit: Duration) -> Read1 {
        let deadline = std::time::Instant::now() + limit;
        match self.fill_until(2, deadline) {
            Ok(true) => {}
            Ok(false) => return Read1::Closed,
            Err(()) => return Read1::Silent,
        }
        let (mut length, mut shift, mut at) = (0usize, 0, 1);
        loop {
            match self.fill_until(at + 1, deadline) {
                Ok(true) => {}
                Ok(false) => return Read1::Closed,
                Err(()) => return Read1::Silent,
            }
            let byte = self.buffer[at];
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            at += 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        match self.fill_until(at + length, deadline) {
            Ok(true) => {}
            Ok(false) => return Read1::Closed,
            Err(()) => return Read1::Silent,
        }
        let first = self.buffer[0];
        let body = self.buffer[at..at + length].to_vec();
        self.buffer.drain(..at + length);
        Read1::Packet(first, body)
    }

    fn read(&mut self) -> Read1 {
        match self.read_within(Duration::from_secs(5)) {
            Read1::Silent => {
                panic!("conformance-guard: read-decided (no packet and no close in 5 s)")
            }
            other => other,
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn is_success(read: &Read1) -> bool {
    matches!(read, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] == 0)
}

/// A level 4 CONNECT of `client_id` with a QoS 1 Will on `topic`.
fn connect_with_will(client_id: &[u8], topic: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(V311);
    body.push(0x02 | 0x04 | 0x08);
    body.extend_from_slice(&60u16.to_be_bytes());
    bytes_field(client_id, &mut body);
    bytes_field(topic, &mut body);
    bytes_field(b"gone", &mut body);
    packet(0x10, &body)
}

/// A level 4 PUBLISH of `topic` at `qos`.
fn publish(topic: &[u8], qos: u8, packet_id: u16) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.push(b'v');
    packet(0x30 | (qos << 1), &body)
}

#[test]
fn a_denied_publish_behind_a_waiting_publication_decides_the_close_before_the_disconnect() {
    const GRANTED: &[u8] = b"atelier/capteur-1";
    let broker = Broker::start();
    let mut client = Client::open(&broker, "sensor");
    client.send(&connect_with_will(b"capteur-1", GRANTED));
    let first = client.read();
    assert!(is_success(&first), "{first:02x?}");
    // Eight QoS 2 exchanges fill the window.
    for id in 1..=8u16 {
        client.send(&publish(GRANTED, 2, id));
        assert_eq!(
            client.read(),
            Read1::Packet(0x50, id.to_be_bytes().to_vec())
        );
    }
    // The ninth waits for a slot; the denied PUBLISH and the DISCONNECT
    // are kept behind it; then the stream ends.
    let mut burst = publish(GRANTED, 2, 9);
    burst.extend_from_slice(&publish(b"not/granted", 0, 0));
    burst.extend_from_slice(&[0xe0, 0]);
    client.send(&burst);
    // The burst is read before the client's process ends its stream.
    std::thread::sleep(Duration::from_millis(300));
    drop(client);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let code = loop {
        let events = std::fs::read_to_string(broker.dir.join("events.jsonl")).unwrap_or_default();
        let closes: Vec<String> = events
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == "connection_closed")
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect();
        if let Some(code) = closes.last() {
            break code.clone();
        }
        assert!(std::time::Instant::now() < deadline, "no close");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(code, "not_authorized");
}

/// A PUBLISH the policy denies, held behind a CONNECT whose Open is still
/// pending, then a DISCONNECT and the end, all in one burst: the policy
/// judges the held PUBLISH as the ordinary reading does after the
/// CONNACK, and the close is its refusal, not the DISCONNECT behind it.
/// (If the Open commits before the end is read, the ordinary reading
/// itself decides; either way the close is the refusal.)
#[test]
fn a_denied_publish_held_behind_a_pending_open_decides_the_close_before_the_disconnect() {
    let broker = Broker::start();
    let mut client = Client::open(&broker, "sensor");
    let mut burst = connect_with_will(b"capteur-1", b"atelier/capteur-1");
    burst.extend_from_slice(&publish(b"not/granted", 0, 0));
    burst.extend_from_slice(&[0xe0, 0]);
    client.send(&burst);
    // The end follows as soon as the broker has read the CONNECT.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !std::fs::read_to_string(broker.dir.join("events.jsonl"))
        .unwrap_or_default()
        .contains("\"connect_validated\"")
    {
        assert!(std::time::Instant::now() < deadline, "no CONNECT read");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(client);
    let code = loop {
        let events = std::fs::read_to_string(broker.dir.join("events.jsonl")).unwrap_or_default();
        let closes: Vec<String> = events
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == "connection_closed")
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect();
        if let Some(code) = closes.last() {
            break code.clone();
        }
        assert!(std::time::Instant::now() < deadline, "no close");
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(code, "not_authorized");
}

fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}
