//! Authorization on the mTLS listener read on the wire (slice 5 of lot 13),
//! at level 5 and at level 4: a ClientID the client certificate is not
//! granted, and a PUBLISH to a topic it is not granted.
//!
//! A real executable with its TLS listener, credentials made by the
//! repository's demonstration PKI (`tests/pki/demo-pki.py`, which runs
//! `openssl`), and `openssl s_client` as the TLS transport of a minimal
//! client written here, whose decoder is independent of the product codec.
//! Native witnesses of the conformance gate: `conformance-guard: <name>`
//! names what must hold before a claim is graded, `conformance-assert:
//! <name>` the claim's own observation. A close is read as the end of the
//! TLS stream after a PINGREQ that an open connection would answer.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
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
            "mqttiumd-mtls-wire-{}-{}",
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

fn connect(level: u8, client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.push(level);
    body.push(0x02);
    body.extend_from_slice(&60u16.to_be_bytes());
    if level == V5 {
        body.push(0);
    }
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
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

fn connected(broker: &Broker, level: u8, client_id: &[u8]) -> Client {
    let mut client = Client::open(broker, "sensor");
    client.send(&connect(level, client_id));
    let first = client.read();
    assert!(
        is_success(&first),
        "conformance-guard: granted-client-id-accepted ({first:02x?})"
    );
    client
}

#[test]
fn a_client_id_not_granted_to_the_certificate_is_refused_then_closed() {
    let broker = Broker::start();
    // Control: the ClientID the policy grants to this certificate.
    drop(connected(&broker, V5, b"capteur-1"));
    // One deadline from before the unauthorized connection is opened through
    // both the refusing CONNACK and passive TLS closure; well below the 3 s
    // CONNECT deadline so a connection left open cannot be credited.
    let deadline = std::time::Instant::now() + Duration::from_millis(1500);
    let mut client = Client::open(&broker, "sensor");
    client.send(&connect(V5, b"intruder"));
    let first = client.read_within(deadline.saturating_duration_since(std::time::Instant::now()));
    assert!(
        matches!(&first, Read1::Packet(0x20, body) if body.len() >= 2 && body[1] >= 0x80),
        "conformance-guard: unauthorized-client-id-refused ({first:02x?})"
    );
    let after = client.read_within(deadline.saturating_duration_since(std::time::Instant::now()));
    assert!(
        after == Read1::Closed && std::time::Instant::now() <= deadline,
        "conformance-assert: unauthorized-client-id-closed (after {first:02x?}: {after:02x?}, within 1.5 s of open)"
    );
}

/// A QoS 0, 1, or 2 PUBLISH of `topic` at level 4.
fn legacy_publish(topic: &[u8], qos: u8, packet_id: Option<u16>) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    if qos > 0 {
        body.extend_from_slice(&packet_id.expect("QoS > 0 packet id").to_be_bytes());
    }
    body.extend_from_slice(b"reading");
    packet(0x30 | (qos << 1), &body)
}

#[test]
fn a_legacy_unauthorized_publish_is_acknowledged_or_closed() {
    let broker = Broker::start();
    let mut client = connected(&broker, V311, b"capteur-1");
    // Controls: granted QoS 1 and QoS 2 publications complete their normal
    // acknowledgement sequences.
    client.send(&legacy_publish(b"atelier/capteur-1", 1, Some(1)));
    assert_eq!(
        client.read(),
        Read1::Packet(0x40, vec![0, 1]),
        "conformance-guard: granted-publish-acknowledged"
    );
    client.send(&legacy_publish(b"atelier/capteur-1", 2, Some(2)));
    assert_eq!(
        client.read(),
        Read1::Packet(0x50, vec![0, 2]),
        "conformance-guard: granted-qos2-pubrec"
    );
    client.send(&[0x62, 2, 0, 2]);
    assert_eq!(
        client.read(),
        Read1::Packet(0x70, vec![0, 2]),
        "conformance-guard: granted-qos2-pubcomp"
    );
    // Unauthorized QoS 1 PUBLISH sent alone (no PINGREQ): must either close or
    // answer with PUBACK(3) on its own.
    client.send(&legacy_publish(b"atelier/other", 1, Some(3)));
    let q1 = client.read_within(Duration::from_secs(1));
    assert!(
        q1 == Read1::Closed || q1 == Read1::Packet(0x40, vec![0, 3]),
        "conformance-assert: unauthorized-publish-acked-or-closed (QoS 1 alone: {q1:02x?})"
    );
    // Unauthorized QoS 2 PUBLISH sent alone on a fresh connection: must either
    // close or complete the normal QoS 2 PUBREC -> PUBREL -> PUBCOMP sequence.
    let mut client2 = connected(&broker, V311, b"capteur-1");
    client2.send(&legacy_publish(b"atelier/other", 2, Some(4)));
    let q2 = client2.read_within(Duration::from_secs(1));
    match q2 {
        Read1::Closed => {}
        Read1::Packet(0x50, body) if body == [0, 4] => {
            client2.send(&[0x62, 2, 0, 4]);
            let comp = client2.read_within(Duration::from_secs(1));
            assert_eq!(
                comp,
                Read1::Packet(0x70, vec![0, 4]),
                "conformance-assert: unauthorized-publish-acked-or-closed (QoS 2 PUBCOMP after PUBREC: {comp:02x?})"
            );
        }
        other => panic!(
            "conformance-assert: unauthorized-publish-acked-or-closed (QoS 2 alone: {other:02x?})"
        ),
    }
    // Unauthorized QoS 0 PUBLISH sent alone without a Packet Identifier: must
    // either close passively or take the normal QoS 0 outcome (no ack).
    let mut client0 = connected(&broker, V311, b"capteur-1");
    client0.send(&legacy_publish(b"atelier/other", 0, None));
    match client0.read_within(Duration::from_millis(500)) {
        Read1::Closed => {}
        Read1::Silent => {
            client0.send(&[0xc0, 0]);
            let after = client0.read_within(Duration::from_secs(1));
            assert!(
                after == Read1::Closed || after == Read1::Packet(0xd0, vec![]),
                "conformance-assert: unauthorized-publish-acked-or-closed (QoS 0 unexpected response before PINGRESP: {after:02x?})"
            );
        }
        other => panic!(
            "conformance-assert: unauthorized-publish-acked-or-closed (QoS 0 alone got unexpected packet: {other:02x?})"
        ),
    }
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
