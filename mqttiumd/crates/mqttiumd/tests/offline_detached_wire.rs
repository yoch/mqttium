//! MQTT 3.1.1 messages stored for a persistent session that is certainly
//! detached: the subscriber disconnects, the broker process is stopped
//! cleanly and started again on the same store, and only then are the
//! QoS 1 and QoS 2 publications sent, so that no connection of the
//! subscriber exists in the process that admits them.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec. Native witness of the
//! conformance gate: a message `conformance-guard: <name>` names what must
//! hold before the claim is graded, `conformance-assert: <name>` the claim's
//! own observation. What the subscriber reads is bounded by a positive
//! marker, a fresh publication.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

/// MQTT 3.1.1.
const LEVEL: u8 = 4;

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
}

impl Broker {
    fn start(dir: &Path) -> Self {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(extra.split_whitespace());
        }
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
        Self {
            child: Some(child),
            addr,
        }
    }

    /// A clean stop (SIGINT), which must succeed.
    fn stop(mut self) {
        let mut child = self.child.take().expect("a running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "conformance-guard: stopped-cleanly ({status})"
                );
                return;
            }
            assert!(
                Instant::now() < deadline,
                "conformance-guard: stopped-cleanly (within 5 s)"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn temp_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mqttiumd-detached-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut n = body.len();
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

struct Client {
    stream: TcpStream,
}

impl Client {
    /// CONNECT at level 4, CleanSession 0 unless `clean`. Returns the client
    /// and the Session Present flag.
    fn connect(addr: SocketAddr, id: &str, clean: bool) -> (Self, bool) {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(LEVEL);
        body.push(if clean { 0x02 } else { 0x00 });
        body.extend_from_slice(&60u16.to_be_bytes());
        text(id, &mut body);
        let mut client = Self { stream };
        client.send(&packet(0x10, &body));
        let (first, connack) = client.read();
        assert!(
            first == 0x20 && connack.len() == 2 && connack[1] == 0,
            "conformance-guard: connected ({id}: {first:#04x} {connack:02x?})"
        );
        (client, connack[0] & 1 == 1)
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut first = [0u8; 1];
        self.stream
            .read_exact(&mut first)
            .expect("read packet type");
        let (mut length, mut shift) = (0usize, 0);
        loop {
            let mut byte = [0u8; 1];
            self.stream
                .read_exact(&mut byte)
                .expect("read remaining length");
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; length];
        self.stream.read_exact(&mut body).expect("read body");
        (first[0], body)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn ack(&mut self, first: u8, packet_id: u16) {
        self.send(&packet(first, &packet_id.to_be_bytes()));
    }

    fn subscribe(&mut self, packet_id: u16, filter: &str, qos: u8) {
        let mut body = packet_id.to_be_bytes().to_vec();
        text(filter, &mut body);
        body.push(qos);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert!(
            first == 0x90 && suback == [&packet_id.to_be_bytes()[..], &[qos]].concat(),
            "conformance-guard: subscribed ({first:#04x} {suback:02x?})"
        );
    }

    /// Publishes and completes the publisher's side of the exchange: the
    /// broker has taken the publication when this returns.
    fn publish(&mut self, packet_id: u16, topic: &str, payload: &[u8], qos: u8) {
        let mut body = Vec::new();
        text(topic, &mut body);
        body.extend_from_slice(&packet_id.to_be_bytes());
        body.extend_from_slice(payload);
        self.send(&packet(0x30 | (qos << 1), &body));
        let id = packet_id.to_be_bytes();
        let (first, ack) = self.read();
        if qos == 1 {
            assert!(
                first == 0x40 && ack == id,
                "conformance-guard: published ({topic}: {first:#04x} {ack:02x?})"
            );
            return;
        }
        assert!(
            first == 0x50 && ack == id,
            "conformance-guard: published ({topic}: {first:#04x} {ack:02x?})"
        );
        self.ack(0x62, packet_id);
        let (first, ack) = self.read();
        assert!(
            first == 0x70 && ack == id,
            "conformance-guard: published ({topic}: {first:#04x} {ack:02x?})"
        );
    }

    /// (topic, payload) of a PUBLISH body; a QoS 1 or QoS 2 one is answered
    /// (PUBACK or PUBREC) so that the stream goes on.
    fn take_publish(&mut self, first: u8, body: &[u8]) -> (String, Vec<u8>) {
        let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = String::from_utf8(body[2..2 + length].to_vec()).expect("a UTF-8 topic");
        let mut at = 2 + length;
        match (first >> 1) & 3 {
            0 => {}
            qos => {
                let id = u16::from_be_bytes([body[at], body[at + 1]]);
                at += 2;
                self.ack(if qos == 1 { 0x40 } else { 0x50 }, id);
            }
        }
        (topic, body[at..].to_vec())
    }
}

#[test]
fn messages_published_while_the_session_is_detached_are_stored_v311() {
    let dir = temp_dir();
    let id = "detached";
    let broker = Broker::start(&dir);
    let (mut subscriber, _) = Client::connect(broker.addr, id, false);
    subscriber.subscribe(1, "t/+", 2);
    subscriber.send(&[0xe0, 0]);
    drop(subscriber);
    broker.stop();

    // A new broker process on the same store: the session is stored, and
    // no connection of its client exists in this process.
    let broker = Broker::start(&dir);
    let (mut publisher, _) = Client::connect(broker.addr, "detached-pub", true);
    publisher.publish(21, "t/a", b"A", 1);
    publisher.publish(22, "t/b", b"B", 2);
    publisher.publish(23, "t/c", b"C", 2);

    // Resume: what is read before a fresh marker on `t/m`.
    let (mut subscriber, present) = Client::connect(broker.addr, id, false);
    assert!(present, "conformance-guard: session-resumed");
    publisher.publish(24, "t/m", b"marker", 1);
    let mut stored = Vec::new();
    loop {
        let (first, body) = subscriber.read();
        if first & 0xf0 == 0x30 {
            let read = subscriber.take_publish(first, &body);
            if read == ("t/m".to_owned(), b"marker".to_vec()) {
                break;
            }
            stored.push(read);
        }
        assert!(
            stored.len() <= 8,
            "conformance-guard: marker-reached ({stored:?})"
        );
    }
    stored.sort();
    assert!(
        stored
            == [
                ("t/a".to_owned(), b"A".to_vec()),
                ("t/b".to_owned(), b"B".to_vec()),
                ("t/c".to_owned(), b"C".to_vec()),
            ],
        "conformance-assert: offline-messages-stored (published after a restart, with no connection of the session in that process; read before the marker: {stored:?})"
    );
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
