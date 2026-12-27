//! Gap 5 of `lot18/durable-promises.md`: a route lost or resurrected across
//! SIGKILL, at MQTT 5.0 and MQTT 3.1.1.
//!
//! Pure outside-only wire tests: nothing imported from inside the broker
//! crate, no real-clock verdict, bounded waits on socket bytes only, and
//! SQLite databases kept under `/dev/shm` and removed on drop.
//!
//! Run 1 kills the broker immediately after a successful SUBACK; Run 2 kills
//! a separate broker immediately after a successful UNSUBACK. In both runs
//! the persistent subscriber resumes without subscribing, a publisher sends
//! NEW bytes on the target topic followed by a control message on a separate
//! permanently subscribed topic, and the subscriber reads up to the control
//! message: the new bytes must arrive only in Run 1, and the control message
//! must arrive in both.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);
const V5: u8 = 5;
const V311: u8 = 4;
const EXPIRY: u32 = 600;
const TARGET_TOPIC: &str = "durable/route/target";
const CONTROL_TOPIC: &str = "durable/route/control";
const NEW_BYTES: &[u8] = b"new-bytes-after-restart";
const CONTROL_BYTES: &[u8] = b"control-barrier";

struct Case(PathBuf);

impl Case {
    fn new(name: &str) -> Self {
        static SERIAL: AtomicU32 = AtomicU32::new(0);
        let root = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let dir = root.join(format!(
            "mqttiumd-durable-route-{name}-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create case dir");
        Self(dir)
    }

    fn start(&self, label: &str) -> Broker {
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command
            .arg("--db")
            .arg(self.0.join("store.sqlite"))
            .args(["--storage-mode", "durable"])
            .args(["--listen", "127.0.0.1:0"])
            .arg("--events")
            .arg(self.0.join(format!("{label}.events.jsonl")));
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("broker stdout"))
            .read_line(&mut line)
            .expect("read broker readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.trim_end_matches(',').parse().ok())
            .unwrap_or_else(|| panic!("unexpected readiness line of {label}: {line:?}"));
        Broker {
            child: Some(child),
            addr,
        }
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
}

impl Broker {
    fn kill(mut self) {
        let mut child = self.child.take().expect("running broker");
        child.kill().expect("send SIGKILL");
        let status = child.wait().expect("wait for killed broker");
        assert_eq!(status.signal(), Some(9), "expected SIGKILL, got {status}");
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

fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}

fn push_varint(mut n: usize, out: &mut Vec<u8>) {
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

fn read_varint(bytes: &[u8]) -> (usize, usize) {
    let (mut value, mut shift) = (0usize, 0);
    for (idx, &byte) in bytes.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return (value, idx + 1);
        }
        shift += 7;
    }
    panic!("truncated varint");
}

fn push_text(s: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(s.len()).unwrap().to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn frame(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    push_varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

struct Client {
    stream: TcpStream,
    level: u8,
}

impl Client {
    fn connect(addr: SocketAddr, level: u8, id: &str) -> (Self, bool) {
        let mut stream = TcpStream::connect(addr).expect("connect TCP");
        stream.set_nodelay(true).expect("nodelay");
        stream.set_read_timeout(Some(WAIT)).expect("read timeout");
        stream.set_write_timeout(Some(WAIT)).expect("write timeout");

        let mut body = Vec::new();
        push_text("MQTT", &mut body);
        body.push(level);
        body.push(0x00); // Clean Start / Clean Session = 0 (persistent)
        body.extend_from_slice(&60u16.to_be_bytes());
        if level == V5 {
            body.push(5);
            body.push(0x11);
            body.extend_from_slice(&EXPIRY.to_be_bytes());
        }
        push_text(id, &mut body);
        stream
            .write_all(&frame(0x10, &body))
            .expect("write CONNECT");

        let mut client = Self { stream, level };
        let (first, connack) = client.read_raw();
        assert_eq!(first, 0x20, "expected CONNACK for {id}");
        assert_eq!(connack[1], 0x00, "expected CONNACK success for {id}");
        (client, connack[0] & 1 == 1)
    }

    fn read_raw(&mut self) -> (u8, Vec<u8>) {
        let mut first = [0u8; 1];
        self.stream
            .read_exact(&mut first)
            .expect("read packet type");
        let mut len_bytes = Vec::new();
        loop {
            let mut b = [0u8; 1];
            self.stream
                .read_exact(&mut b)
                .expect("read remaining length");
            len_bytes.push(b[0]);
            if b[0] & 0x80 == 0 {
                break;
            }
        }
        let (len, _) = read_varint(&len_bytes);
        let mut body = vec![0u8; len];
        self.stream.read_exact(&mut body).expect("read packet body");
        (first[0], body)
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("write packet");
    }

    fn subscribe_qos1(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        push_text(filter, &mut body);
        body.push(1);
        self.send(&frame(0x82, &body));
        let (first, suback) = self.read_raw();
        assert_eq!(first, 0x90, "expected SUBACK");
        assert_eq!(u16::from_be_bytes([suback[0], suback[1]]), packet_id);
        assert_eq!(suback.last(), Some(&1), "expected QoS 1 granted");
    }

    fn unsubscribe(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        push_text(filter, &mut body);
        self.send(&frame(0xa2, &body));
        let (first, unsuback) = self.read_raw();
        assert_eq!(first, 0xb0, "expected UNSUBACK");
        assert_eq!(u16::from_be_bytes([unsuback[0], unsuback[1]]), packet_id);
        if self.level == V5 {
            assert_eq!(unsuback.last(), Some(&0x00), "expected UNSUBACK Success");
        } else {
            assert_eq!(unsuback.len(), 2, "MQTT 3.1.1 UNSUBACK has no payload");
        }
    }

    fn publish_qos1(&mut self, packet_id: u16, topic: &str, payload: &[u8]) -> u8 {
        let mut body = Vec::new();
        push_text(topic, &mut body);
        body.extend_from_slice(&packet_id.to_be_bytes());
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(payload);
        self.send(&frame(0x30 | (1 << 1), &body));
        let (first, puback) = self.read_raw();
        assert_eq!(first, 0x40, "expected PUBACK");
        assert_eq!(u16::from_be_bytes([puback[0], puback[1]]), packet_id);
        let reason = if puback.len() >= 3 { puback[2] } else { 0x00 };
        assert!(
            reason < 0x80,
            "expected successful PUBACK, got 0x{reason:02x}"
        );
        reason
    }

    fn read_publish_and_ack(&mut self) -> (String, Vec<u8>) {
        let (first, body) = self.read_raw();
        assert_eq!(first & 0xf0, 0x30, "expected PUBLISH, got 0x{first:02x}");
        let qos = (first >> 1) & 0x03;
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = String::from_utf8(body[2..2 + topic_len].to_vec()).expect("utf8 topic");
        let mut pos = 2 + topic_len;
        if qos > 0 {
            let pid = u16::from_be_bytes([body[pos], body[pos + 1]]);
            pos += 2;
            self.send(&frame(0x40, &pid.to_be_bytes()));
        }
        if self.level == V5 {
            let (prop_len, used) = read_varint(&body[pos..]);
            pos += used + prop_len;
        }
        (topic, body[pos..].to_vec())
    }
}

/// Collects QoS 1 deliveries on `subscriber` until `CONTROL_TOPIC` arrives.
fn collect_until_control(subscriber: &mut Client) -> Vec<(String, Vec<u8>)> {
    let mut seen = Vec::new();
    for _ in 0..8 {
        let (topic, payload) = subscriber.read_publish_and_ack();
        let done = topic == CONTROL_TOPIC;
        seen.push((topic, payload));
        if done {
            return seen;
        }
    }
    panic!("control message never arrived; saw {seen:?}");
}

fn run_kill_after_suback(level: u8, tag: &str) {
    let case = Case::new(tag);
    let sub_id = format!("route-sub-{tag}");
    let pub_id = format!("route-pub-{tag}");

    let broker1 = case.start("run1");
    let (mut sub1, present) = Client::connect(broker1.addr, level, &sub_id);
    assert!(!present);
    sub1.subscribe_qos1(1, CONTROL_TOPIC);
    sub1.subscribe_qos1(2, TARGET_TOPIC);
    // Kill immediately after successful SUBACK.
    broker1.kill();
    drop(sub1);

    let broker2 = case.start("run2");
    // Resume without subscribing again.
    let (mut sub2, present) = Client::connect(broker2.addr, level, &sub_id);
    assert!(
        present,
        "subscriber session lost after kill right after SUBACK"
    );

    let (mut pub2, _) = Client::connect(broker2.addr, level, &pub_id);
    let target_reason = pub2.publish_qos1(10, TARGET_TOPIC, NEW_BYTES);
    if level == V5 {
        assert_eq!(
            target_reason, 0x00,
            "target route should match subscriber after SUBACK recovery"
        );
    }
    pub2.publish_qos1(11, CONTROL_TOPIC, CONTROL_BYTES);

    let received = collect_until_control(&mut sub2);
    assert_eq!(
        received,
        vec![
            (TARGET_TOPIC.to_owned(), NEW_BYTES.to_vec()),
            (CONTROL_TOPIC.to_owned(), CONTROL_BYTES.to_vec()),
        ],
        "new bytes and control must both arrive after kill right after SUBACK"
    );
}

fn run_kill_after_unsuback(level: u8, tag: &str) {
    let case = Case::new(tag);
    let sub_id = format!("route-sub-{tag}");
    let pub_id = format!("route-pub-{tag}");

    let broker1 = case.start("run1");
    let (mut sub1, present) = Client::connect(broker1.addr, level, &sub_id);
    assert!(!present);
    sub1.subscribe_qos1(1, CONTROL_TOPIC);
    sub1.subscribe_qos1(2, TARGET_TOPIC);
    sub1.unsubscribe(3, TARGET_TOPIC);
    // Kill immediately after successful UNSUBACK.
    broker1.kill();
    drop(sub1);

    let broker2 = case.start("run2");
    // Resume without subscribing again.
    let (mut sub2, present) = Client::connect(broker2.addr, level, &sub_id);
    assert!(
        present,
        "subscriber session lost after kill right after UNSUBACK"
    );

    let (mut pub2, _) = Client::connect(broker2.addr, level, &pub_id);
    let target_reason = pub2.publish_qos1(10, TARGET_TOPIC, NEW_BYTES);
    if level == V5 {
        assert_eq!(
            target_reason, 0x10,
            "unsubscribed route must not match after UNSUBACK recovery"
        );
    }
    pub2.publish_qos1(11, CONTROL_TOPIC, CONTROL_BYTES);

    let received = collect_until_control(&mut sub2);
    assert_eq!(
        received,
        vec![(CONTROL_TOPIC.to_owned(), CONTROL_BYTES.to_vec())],
        "new bytes must NOT arrive after kill right after UNSUBACK; control must"
    );
}

#[test]
fn route_survives_kill_after_suback_v5() {
    run_kill_after_suback(V5, "suback-v5");
}

#[test]
fn route_survives_kill_after_suback_v311() {
    run_kill_after_suback(V311, "suback-v311");
}

#[test]
fn route_stays_removed_after_kill_after_unsuback_v5() {
    run_kill_after_unsuback(V5, "unsuback-v5");
}

#[test]
fn route_stays_removed_after_kill_after_unsuback_v311() {
    run_kill_after_unsuback(V311, "unsuback-v311");
}
