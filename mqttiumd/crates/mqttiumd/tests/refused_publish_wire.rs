//! A PUBLISH its client may not make, read on the wire (record 0081): one on
//! a topic reserved for the broker (`$SYS`, `$share`), refused with or
//! without access rules, as Mosquitto 2.1.4 refuses it. Nothing is routed
//! and the connection stays. MQTT 5: QoS 1 gets PUBACK 0x87, QoS 2 PUBREC
//! 0x87 and no PUBREL is expected, QoS 0 nothing. MQTT 3.1.1: the plain
//! PUBACK, and for QoS 2 the plain PUBREC / PUBREL / PUBCOMP flow.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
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
    fn start(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-refused-{name}-{}-{}",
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
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.child.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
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

fn read_varint(bytes: &[u8]) -> usize {
    let (mut value, mut shift) = (0usize, 0);
    for byte in bytes {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
    panic!("a truncated variable byte integer");
}

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

struct Client {
    stream: TcpStream,
    level: u8,
}

impl Client {
    fn connect(addr: SocketAddr, level: u8, id: &str) -> Self {
        let mut stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.push(level);
        body.push(0x02);
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            body.push(0);
        }
        text(id, &mut body);
        stream.write_all(&packet(0x10, &body)).unwrap();
        let mut client = Self { stream, level };
        let (first, connack) = client.read();
        assert_eq!(first, 0x20, "a CONNACK");
        assert_eq!(connack[1], 0, "a successful CONNACK");
        client
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut first = [0u8; 1];
        self.stream
            .read_exact(&mut first)
            .expect("read packet type");
        let mut length = Vec::new();
        loop {
            let mut byte = [0u8; 1];
            self.stream
                .read_exact(&mut byte)
                .expect("read remaining length");
            length.push(byte[0]);
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; read_varint(&length)];
        self.stream.read_exact(&mut body).expect("read body");
        (first[0], body)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn subscribe(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        text(filter, &mut body);
        body.push(1);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert_eq!(first, 0x90, "a SUBACK");
        assert_eq!(suback.last(), Some(&1), "granted");
    }

    fn publish(&mut self, packet_id: u16, topic: &str, qos: u8) {
        let mut body = Vec::new();
        text(topic, &mut body);
        if qos > 0 {
            body.extend_from_slice(&packet_id.to_be_bytes());
        }
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(b"payload");
        self.send(&packet(0x30 | (qos << 1), &body));
    }

    /// The next packet, which must be the PINGRESP of a PINGREQ sent now:
    /// the connection is open and answered nothing else in between.
    fn alive(&mut self) {
        self.send(&[0xc0, 0]);
        let (first, _) = self.read();
        assert_eq!(first, 0xd0, "a PINGRESP, the connection still open");
    }
}

fn observer(addr: SocketAddr, name: &str) -> Client {
    let mut observer = Client::connect(addr, V5, name);
    observer.subscribe(1, "$SYS/+");
    observer.subscribe(2, "marker");
    observer
}

/// The first PUBLISH the observer reads is the marker: nothing refused
/// before it was routed.
fn only_the_marker(observer: &mut Client, publisher: &mut Client) {
    publisher.publish(9, "marker", 1);
    let (first, puback) = publisher.read();
    assert_eq!(first, 0x40, "the marker's PUBACK");
    assert!(puback.len() == 2 || puback[2] < 0x80, "the marker accepted");
    let (first, body) = observer.read();
    assert_eq!(first & 0xf0, 0x30, "a PUBLISH");
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    assert_eq!(&body[2..2 + len], b"marker", "nothing refused was routed");
}

#[test]
fn mqtt5_publish_on_broker_topics_refused_with_0x87_connection_kept() {
    let broker = Broker::start("v5");
    let mut observer = observer(broker.addr, "observer-v5");
    let mut client = Client::connect(broker.addr, V5, "publisher-v5");
    for (id, topic) in [(1u16, "$SYS/x"), (2, "$share/g/t")] {
        client.publish(id, topic, 1);
        let (first, puback) = client.read();
        assert_eq!(
            (first, puback.as_slice()),
            (0x40, &[0, id as u8, 0x87][..]),
            "{topic}"
        );
        client.alive();
    }
    client.publish(3, "$SYS/y", 2);
    let (first, pubrec) = client.read();
    assert_eq!((first, pubrec.as_slice()), (0x50, &[0, 3, 0x87][..]));
    // The exchange ended at the PUBREC: no PUBREL is sent, and the
    // identifier is free again.
    client.alive();
    client.publish(3, "$SYS/z", 2);
    let (first, pubrec) = client.read();
    assert_eq!(
        (first, pubrec.as_slice()),
        (0x50, &[0, 3, 0x87][..]),
        "identifier reused"
    );
    client.publish(0, "$SYS/q0", 0);
    client.alive();
    only_the_marker(&mut observer, &mut client);
}

#[test]
fn mqtt311_publish_on_broker_topics_answered_plainly_not_routed() {
    let broker = Broker::start("v311");
    let mut observer = observer(broker.addr, "observer-v311");
    let mut client = Client::connect(broker.addr, V311, "publisher-v311");
    client.publish(1, "$SYS/x", 1);
    let (first, puback) = client.read();
    assert_eq!((first, puback.as_slice()), (0x40, &[0, 1][..]));
    client.publish(2, "$SYS/y", 2);
    let (first, pubrec) = client.read();
    assert_eq!((first, pubrec.as_slice()), (0x50, &[0, 2][..]));
    client.send(&packet(0x62, &2u16.to_be_bytes()));
    let (first, pubcomp) = client.read();
    assert_eq!(
        (first, pubcomp.as_slice()),
        (0x70, &[0, 2][..]),
        "the normal flow ends"
    );
    client.publish(0, "$SYS/q0", 0);
    client.alive();
    only_the_marker(&mut observer, &mut client);
}
