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

use crate::support::{
    Broker, Client, broker_command, packet as frame, read_varint, text as push_text,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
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
        Broker::start_list(&mut command)
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Client {
    fn open_route(addr: SocketAddr, level: u8, id: &str) -> (Self, bool) {
        Self::persistent(addr, level, id, None, EXPIRY, WAIT)
    }

    fn subscribe_qos1(&mut self, packet_id: u16, filter: &str) {
        let mut body = packet_id.to_be_bytes().to_vec();
        if self.level == V5 {
            body.push(0);
        }
        push_text(filter, &mut body);
        body.push(1);
        self.send(&frame(0x82, &body));
        let (first, suback) = self.read();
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
        let (first, unsuback) = self.read();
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
        let (first, puback) = self.read();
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
        let (first, body) = self.read();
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
    let (mut sub1, present) = Client::open_route(broker1.addr, level, &sub_id);
    assert!(!present);
    sub1.subscribe_qos1(1, CONTROL_TOPIC);
    sub1.subscribe_qos1(2, TARGET_TOPIC);
    // Kill immediately after successful SUBACK.
    broker1.kill();
    drop(sub1);

    let broker2 = case.start("run2");
    // Resume without subscribing again.
    let (mut sub2, present) = Client::open_route(broker2.addr, level, &sub_id);
    assert!(
        present,
        "subscriber session lost after kill right after SUBACK"
    );

    let (mut pub2, _) = Client::open_route(broker2.addr, level, &pub_id);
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
    let (mut sub1, present) = Client::open_route(broker1.addr, level, &sub_id);
    assert!(!present);
    sub1.subscribe_qos1(1, CONTROL_TOPIC);
    sub1.subscribe_qos1(2, TARGET_TOPIC);
    sub1.unsubscribe(3, TARGET_TOPIC);
    // Kill immediately after successful UNSUBACK.
    broker1.kill();
    drop(sub1);

    let broker2 = case.start("run2");
    // Resume without subscribing again.
    let (mut sub2, present) = Client::open_route(broker2.addr, level, &sub_id);
    assert!(
        present,
        "subscriber session lost after kill right after UNSUBACK"
    );

    let (mut pub2, _) = Client::open_route(broker2.addr, level, &pub_id);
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
