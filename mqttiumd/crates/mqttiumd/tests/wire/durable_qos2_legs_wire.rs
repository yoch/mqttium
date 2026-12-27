//! Gap 2 of `lot18/durable-promises.md`: QoS 2 interrupted by SIGKILL at
//! each protocol step across both legs, at MQTT 5.0 and MQTT 3.1.1.
//!
//! Pure outside-only wire tests: nothing imported from inside the broker
//! crate, no real-clock verdict, bounded waits on socket bytes only, and
//! SQLite databases kept under `/dev/shm` and removed on drop.
//!
//! Each test opens two persistent clients (publisher and subscriber), sends
//! one QoS 2 publication, kills the broker process with SIGKILL at one of
//! three boundaries:
//!   1. after the publisher receives PUBREC (and the subscriber has received
//!      the first outgoing PUBLISH without sending PUBREC);
//!   2. after the inbound release is committed in SQLite and before the
//!      publisher reads PUBCOMP (observed via `MSG_PEEK` on `0x70`);
//!   3. after the subscriber receives the outgoing PUBREL and before it
//!      sends PUBCOMP.
//!
//! Both clients then resume on a restarted broker with their own protocol
//! state intact, repeat their outstanding packet, verify exactly one logical
//! delivery with the right phase and identifier, reuse the publisher's
//! packet identifier for a fresh QoS 2 publication, and confirm nothing is
//! left outstanding via a clean reconnect + PINGREQ/PINGRESP barrier.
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
const TOPIC: &str = "durable/qos2/legs";
const PUB_PID: u16 = 42;
const FIRST_PAYLOAD: &[u8] = b"qos2-once-only";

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
            "mqttiumd-durable-qos2-{name}-{}-{}",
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

#[derive(Debug, PartialEq, Eq)]
struct ReceivedPublish {
    dup: bool,
    qos: u8,
    topic: String,
    packet_id: Option<u16>,
    payload: Vec<u8>,
}

struct Client {
    stream: TcpStream,
    level: u8,
}

impl Client {
    /// Connects a persistent session (`Clean Start 0` / `Clean Session 0`).
    /// For MQTT 5.0 sets Session Expiry Interval = 600 s and optionally
    /// Receive Maximum = `receive_max`.
    fn connect(addr: SocketAddr, level: u8, id: &str, receive_max: Option<u16>) -> (Self, bool) {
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
            let mut props = Vec::new();
            props.push(0x11);
            props.extend_from_slice(&EXPIRY.to_be_bytes());
            if let Some(rm) = receive_max {
                props.push(0x21);
                props.extend_from_slice(&rm.to_be_bytes());
            }
            push_varint(props.len(), &mut body);
            body.extend_from_slice(&props);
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

    fn subscribe_qos2(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        push_text(filter, &mut body);
        body.push(2);
        self.send(&frame(0x82, &body));
        let (first, suback) = self.read_raw();
        assert_eq!(first, 0x90, "expected SUBACK");
        assert_eq!(u16::from_be_bytes([suback[0], suback[1]]), packet_id);
        assert_eq!(suback.last(), Some(&2), "expected QoS 2 granted");
    }

    fn send_publish_qos2(&mut self, packet_id: u16, dup: bool, topic: &str, payload: &[u8]) {
        let mut body = Vec::new();
        push_text(topic, &mut body);
        body.extend_from_slice(&packet_id.to_be_bytes());
        if self.level == V5 {
            body.push(0);
        }
        body.extend_from_slice(payload);
        let flags = 0x30 | if dup { 0x08 } else { 0x00 } | (2 << 1);
        self.send(&frame(flags, &body));
    }

    fn read_pubrec(&mut self, expected_pid: u16) -> u8 {
        let (first, body) = self.read_raw();
        assert_eq!(first, 0x50, "expected PUBREC, got 0x{first:02x}");
        let pid = u16::from_be_bytes([body[0], body[1]]);
        assert_eq!(pid, expected_pid, "PUBREC packet identifier mismatch");
        if body.len() >= 3 { body[2] } else { 0x00 }
    }

    fn send_pubrec(&mut self, packet_id: u16) {
        self.send(&frame(0x50, &packet_id.to_be_bytes()));
    }

    fn send_pubrel(&mut self, packet_id: u16) {
        self.send(&frame(0x62, &packet_id.to_be_bytes()));
    }

    fn read_pubrel(&mut self, expected_pid: u16) {
        let (first, body) = self.read_raw();
        assert_eq!(first, 0x62, "expected PUBREL, got 0x{first:02x}");
        let pid = u16::from_be_bytes([body[0], body[1]]);
        assert_eq!(pid, expected_pid, "PUBREL packet identifier mismatch");
        assert!(
            body.len() == 2 || body[2] == 0x00,
            "unexpected PUBREL reason"
        );
    }

    fn send_pubcomp(&mut self, packet_id: u16) {
        self.send(&frame(0x70, &packet_id.to_be_bytes()));
    }

    fn read_pubcomp(&mut self, expected_pid: u16) -> u8 {
        let (first, body) = self.read_raw();
        assert_eq!(first, 0x70, "expected PUBCOMP, got 0x{first:02x}");
        let pid = u16::from_be_bytes([body[0], body[1]]);
        assert_eq!(pid, expected_pid, "PUBCOMP packet identifier mismatch");
        if body.len() >= 3 { body[2] } else { 0x00 }
    }

    /// Waits via `MSG_PEEK` until the broker has emitted PUBCOMP (`0x70`)
    /// onto the TCP stream—proving ReleaseInbound committed—without the
    /// client reading or consuming the packet.
    fn peek_pubcomp_arrived(&self, expected_pid: u16) {
        let mut buf = [0u8; 8];
        let n = self.stream.peek(&mut buf).expect("peek PUBCOMP bytes");
        assert!(n >= 1, "expected PUBCOMP bytes before EOF");
        assert_eq!(
            buf[0], 0x70,
            "expected PUBCOMP header 0x70, got 0x{:02x}",
            buf[0]
        );
        if n >= 4 {
            assert_eq!(
                u16::from_be_bytes([buf[2], buf[3]]),
                expected_pid,
                "peeked PUBCOMP packet id mismatch"
            );
        }
    }

    fn read_publish(&mut self) -> ReceivedPublish {
        let (first, body) = self.read_raw();
        assert_eq!(first & 0xf0, 0x30, "expected PUBLISH, got 0x{first:02x}");
        let dup = (first & 0x08) != 0;
        let qos = (first >> 1) & 0x03;
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = String::from_utf8(body[2..2 + topic_len].to_vec()).expect("utf8 topic");
        let mut pos = 2 + topic_len;
        let packet_id = if qos > 0 {
            let pid = u16::from_be_bytes([body[pos], body[pos + 1]]);
            pos += 2;
            Some(pid)
        } else {
            None
        };
        if self.level == V5 {
            let (prop_len, used) = read_varint(&body[pos..]);
            pos += used + prop_len;
        }
        let payload = body[pos..].to_vec();
        ReceivedPublish {
            dup,
            qos,
            topic,
            packet_id,
            payload,
        }
    }

    fn ping_expect_quiet(&mut self) {
        self.send(&[0xc0, 0x00]);
        let (first, body) = self.read_raw();
        assert_eq!(
            (first, body.as_slice()),
            (0xd0, &[][..]),
            "expected clean PINGRESP with nothing outstanding, got 0x{first:02x}"
        );
    }
}

/// Completes a fresh QoS 2 publication reusing `PUB_PID`, confirms the
/// subscriber receives only that fresh message (no stray duplicate or
/// leftover PUBREL), then reconnects both sessions and checks a clean
/// PINGRESP barrier to prove nothing remains outstanding.
fn verify_reuse_and_nothing_outstanding(
    addr: SocketAddr,
    level: u8,
    pub_id: &str,
    sub_id: &str,
    publisher: &mut Client,
    subscriber: &mut Client,
    reused_payload: &[u8],
) {
    publisher.send_publish_qos2(PUB_PID, false, TOPIC, reused_payload);
    assert_eq!(publisher.read_pubrec(PUB_PID), 0x00, "reused PUBREC");
    publisher.send_pubrel(PUB_PID);
    assert_eq!(publisher.read_pubcomp(PUB_PID), 0x00, "reused PUBCOMP");

    let msg = subscriber.read_publish();
    assert_eq!(msg.topic, TOPIC);
    assert_eq!(msg.qos, 2);
    assert!(!msg.dup, "fresh reused message must have DUP=0");
    assert_eq!(
        msg.payload, reused_payload,
        "unexpected payload before reused message (possible duplicate delivery)"
    );
    let pid2 = msg.packet_id.expect("QoS 2 packet id");
    subscriber.send_pubrec(pid2);
    subscriber.read_pubrel(pid2);
    subscriber.send_pubcomp(pid2);

    // Reconnect both sessions (takeover): any still-unacknowledged outbound
    // PUBLISH or PUBREL would be replayed ahead of PINGRESP.
    let (mut pub_check, pub_present) = Client::connect(addr, level, pub_id, None);
    assert!(pub_present, "publisher session should still be present");
    pub_check.ping_expect_quiet();

    let (mut sub_check, sub_present) = Client::connect(addr, level, sub_id, Some(1));
    assert!(sub_present, "subscriber session should still be present");
    sub_check.ping_expect_quiet();
}

/// Kill point 1: SIGKILL after publisher received PUBREC and subscriber
/// received the initial PUBLISH (before either sends its next packet).
fn run_kill_after_pubrec(level: u8, tag: &str) {
    let case = Case::new(tag);
    let pub_id = format!("qos2-pub-{tag}");
    let sub_id = format!("qos2-sub-{tag}");

    let broker1 = case.start("run1");
    let (mut sub1, sub_present) = Client::connect(broker1.addr, level, &sub_id, Some(1));
    assert!(!sub_present);
    sub1.subscribe_qos2(1, TOPIC);

    let (mut pub1, pub_present) = Client::connect(broker1.addr, level, &pub_id, None);
    assert!(!pub_present);
    pub1.send_publish_qos2(PUB_PID, false, TOPIC, FIRST_PAYLOAD);
    assert_eq!(pub1.read_pubrec(PUB_PID), 0x00, "initial PUBREC");

    let first_delivery = sub1.read_publish();
    assert_eq!(first_delivery.topic, TOPIC);
    assert_eq!(first_delivery.qos, 2);
    assert!(!first_delivery.dup);
    assert_eq!(first_delivery.payload, FIRST_PAYLOAD);
    let out_pid = first_delivery.packet_id.expect("initial outgoing pid");

    broker1.kill();
    drop(pub1);
    drop(sub1);

    let broker2 = case.start("run2");
    let (mut pub2, pub_present) = Client::connect(broker2.addr, level, &pub_id, None);
    assert!(
        pub_present,
        "publisher session lost after kill after PUBREC"
    );
    // Repeat PUBLISH(DUP=1, PUB_PID): recovered inbound AwaitPubrel must
    // re-emit PUBREC without creating a second delivery, then release on PUBREL.
    pub2.send_publish_qos2(PUB_PID, true, TOPIC, FIRST_PAYLOAD);
    assert_eq!(
        pub2.read_pubrec(PUB_PID),
        0x00,
        "resent PUBREC after resume"
    );
    pub2.send_pubrel(PUB_PID);
    assert_eq!(pub2.read_pubcomp(PUB_PID), 0x00, "PUBCOMP after resume");

    let (mut sub2, sub_present) = Client::connect(broker2.addr, level, &sub_id, Some(1));
    assert!(
        sub_present,
        "subscriber session lost after kill after PUBREC"
    );
    // Outbound leg resumes at AwaitPubrec: same identifier, DUP=1.
    let resumed = sub2.read_publish();
    assert_eq!(resumed.topic, TOPIC);
    assert_eq!(resumed.qos, 2);
    assert!(resumed.dup, "resumed unacknowledged PUBLISH must set DUP=1");
    assert_eq!(
        resumed.packet_id,
        Some(out_pid),
        "resumed outgoing PUBLISH must keep its original packet identifier"
    );
    assert_eq!(resumed.payload, FIRST_PAYLOAD);
    sub2.send_pubrec(out_pid);
    sub2.read_pubrel(out_pid);
    sub2.send_pubcomp(out_pid);

    verify_reuse_and_nothing_outstanding(
        broker2.addr,
        level,
        &pub_id,
        &sub_id,
        &mut pub2,
        &mut sub2,
        b"reused-after-pubrec",
    );
}

/// Kill point 2: SIGKILL after ReleaseInbound has committed in SQLite and
/// before the publisher reads PUBCOMP (`MSG_PEEK` observes `0x70`).
fn run_kill_after_release_before_pubcomp_read(level: u8, tag: &str) {
    let case = Case::new(tag);
    let pub_id = format!("qos2-pub-{tag}");
    let sub_id = format!("qos2-sub-{tag}");

    let broker1 = case.start("run1");
    let (mut sub1, sub_present) = Client::connect(broker1.addr, level, &sub_id, Some(1));
    assert!(!sub_present);
    sub1.subscribe_qos2(1, TOPIC);

    let (mut pub1, pub_present) = Client::connect(broker1.addr, level, &pub_id, None);
    assert!(!pub_present);
    pub1.send_publish_qos2(PUB_PID, false, TOPIC, FIRST_PAYLOAD);
    assert_eq!(pub1.read_pubrec(PUB_PID), 0x00, "initial PUBREC");

    let first_delivery = sub1.read_publish();
    assert_eq!(first_delivery.payload, FIRST_PAYLOAD);
    let out_pid = first_delivery.packet_id.expect("initial outgoing pid");

    // Publisher sends PUBREL; wait via MSG_PEEK until PUBCOMP leaves the
    // broker (proving ReleaseInbound committed) without reading PUBCOMP.
    pub1.send_pubrel(PUB_PID);
    pub1.peek_pubcomp_arrived(PUB_PID);

    broker1.kill();
    drop(pub1);
    drop(sub1);

    let broker2 = case.start("run2");
    let (mut pub2, pub_present) = Client::connect(broker2.addr, level, &pub_id, None);
    assert!(pub_present, "publisher session lost after release kill");
    // Publisher never read PUBCOMP, so it repeats PUBREL(PUB_PID).
    pub2.send_pubrel(PUB_PID);
    let comp_reason = pub2.read_pubcomp(PUB_PID);
    if level == V5 {
        assert_eq!(
            comp_reason, 0x92,
            "MQTT 5.0 repeated PUBREL after committed release must return 0x92 Packet Identifier not found"
        );
    } else {
        assert_eq!(comp_reason, 0x00);
    }

    let (mut sub2, sub_present) = Client::connect(broker2.addr, level, &sub_id, Some(1));
    assert!(sub_present, "subscriber session lost after release kill");
    let resumed = sub2.read_publish();
    assert_eq!(resumed.topic, TOPIC);
    assert_eq!(resumed.qos, 2);
    assert!(resumed.dup, "resumed PUBLISH must set DUP=1");
    assert_eq!(resumed.packet_id, Some(out_pid));
    assert_eq!(resumed.payload, FIRST_PAYLOAD);
    sub2.send_pubrec(out_pid);
    sub2.read_pubrel(out_pid);
    sub2.send_pubcomp(out_pid);

    verify_reuse_and_nothing_outstanding(
        broker2.addr,
        level,
        &pub_id,
        &sub_id,
        &mut pub2,
        &mut sub2,
        b"reused-after-release",
    );
}

/// Kill point 3: SIGKILL after the subscriber received the outgoing PUBREL
/// and before it sends PUBCOMP.
fn run_kill_after_outgoing_pubrel_before_pubcomp(level: u8, tag: &str) {
    let case = Case::new(tag);
    let pub_id = format!("qos2-pub-{tag}");
    let sub_id = format!("qos2-sub-{tag}");

    let broker1 = case.start("run1");
    let (mut sub1, sub_present) = Client::connect(broker1.addr, level, &sub_id, Some(1));
    assert!(!sub_present);
    sub1.subscribe_qos2(1, TOPIC);

    let (mut pub1, pub_present) = Client::connect(broker1.addr, level, &pub_id, None);
    assert!(!pub_present);
    pub1.send_publish_qos2(PUB_PID, false, TOPIC, FIRST_PAYLOAD);
    assert_eq!(pub1.read_pubrec(PUB_PID), 0x00);
    pub1.send_pubrel(PUB_PID);
    assert_eq!(pub1.read_pubcomp(PUB_PID), 0x00);

    let first_delivery = sub1.read_publish();
    assert_eq!(first_delivery.topic, TOPIC);
    assert_eq!(first_delivery.qos, 2);
    assert!(!first_delivery.dup);
    assert_eq!(first_delivery.payload, FIRST_PAYLOAD);
    let out_pid = first_delivery.packet_id.expect("initial outgoing pid");
    sub1.send_pubrec(out_pid);
    sub1.read_pubrel(out_pid);

    // Kill before subscriber sends PUBCOMP.
    broker1.kill();
    drop(pub1);
    drop(sub1);

    let broker2 = case.start("run2");
    let (mut sub2, sub_present) = Client::connect(broker2.addr, level, &sub_id, Some(1));
    assert!(
        sub_present,
        "subscriber session lost after outgoing PUBREL kill"
    );
    // Broker must resume at PUBREL (not PUBLISH again) with the exact same id.
    sub2.read_pubrel(out_pid);
    sub2.send_pubcomp(out_pid);

    let (mut pub2, pub_present) = Client::connect(broker2.addr, level, &pub_id, None);
    assert!(
        pub_present,
        "publisher session lost after outgoing PUBREL kill"
    );

    verify_reuse_and_nothing_outstanding(
        broker2.addr,
        level,
        &pub_id,
        &sub_id,
        &mut pub2,
        &mut sub2,
        b"reused-after-out-pubrel",
    );
}

#[test]
fn qos2_kill_after_pubrec_v5() {
    run_kill_after_pubrec(V5, "after-pubrec-v5");
}

#[test]
fn qos2_kill_after_pubrec_v311() {
    run_kill_after_pubrec(V311, "after-pubrec-v311");
}

#[test]
fn qos2_kill_after_release_before_pubcomp_read_v5() {
    run_kill_after_release_before_pubcomp_read(V5, "after-release-v5");
}

#[test]
fn qos2_kill_after_release_before_pubcomp_read_v311() {
    run_kill_after_release_before_pubcomp_read(V311, "after-release-v311");
}

#[test]
fn qos2_kill_after_outgoing_pubrel_before_pubcomp_v5() {
    run_kill_after_outgoing_pubrel_before_pubcomp(V5, "after-out-pubrel-v5");
}

#[test]
fn qos2_kill_after_outgoing_pubrel_before_pubcomp_v311() {
    run_kill_after_outgoing_pubrel_before_pubcomp(V311, "after-out-pubrel-v311");
}
