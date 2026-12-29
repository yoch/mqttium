//! The Subscription Identifiers of what the broker sends (MQTT 5 §3.3.2.3.8 and
//! §3.3.4), against the real executable over loopback TCP, with bytes written
//! here: for a session that is stored and for one that ends with its
//! connection, and once the broker was started again in each storage mode.
//!
//! Native witnesses of the conformance gate: a message `conformance-guard:
//! <name>` names what must hold before a claim is graded, `conformance-assert:
//! <name>` the claim's own observation. No absence is inferred from a silent
//! read: each publication that must have no identifier is read.
#![cfg(target_os = "linux")]

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

static NEXT: AtomicU64 = AtomicU64::new(0);

const LARGEST: u32 = 268_435_455;

/// A Session Expiry Interval: the session is stored. With 0 it ends with its
/// connection, and stays in memory.
const HOUR: u32 = 3_600;

struct Broker {
    child: Option<Child>,
    address: SocketAddr,
    dir: PathBuf,
    mode: &'static str,
}

impl Broker {
    fn start(mode: &'static str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-subscription-identifier-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut broker = Self {
            child: None,
            address: ([127, 0, 0, 1], 0).into(),
            dir,
            mode,
        };
        broker.run("--db");
        broker
    }

    fn run(&mut self, store: &str) {
        let events = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .arg(store)
            .arg(self.dir.join("store.sqlite"))
            .args(["--listen", "127.0.0.1:0", "--storage-mode", self.mode])
            .args(match self.mode {
                "volatile" => &["--snapshot-interval", "3600"][..],
                _ => &[],
            })
            .arg("--events")
            .arg(self.dir.join(format!("events-{events}.jsonl")))
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        said.read_line(&mut line).unwrap();
        let address = line.strip_prefix("mqttiumd ready ");
        let address = address.and_then(|rest| rest.split_whitespace().next());
        self.address = address
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("conformance-guard: ready ({line:?})"));
        // Its pipe stays read.
        std::thread::spawn(move || std::io::copy(&mut said, &mut std::io::sink()));
        self.child = Some(child);
    }

    /// The broker stops as asked, and starts again on what it stored.
    fn starts_again(&mut self) {
        let mut child = self.child.take().unwrap();
        let pid = Pid::from_raw(i32::try_from(child.id()).unwrap());
        kill(pid, Signal::SIGTERM).unwrap();
        let ended = child.wait().unwrap();
        assert!(ended.success(), "conformance-guard: stopped");
        self.run("--existing-db");
    }

    fn client(&self, id: &str) -> Client {
        Client::connect(self.address, (5, HOUR), id, None).0
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Client {
    stream: TcpStream,
    /// The packets that came before the PUBREL that was awaited, in order.
    before: VecDeque<(u8, Vec<u8>)>,
}

/// A publication read: its topic, its identifiers in ascending order and its
/// payload.
type Read1 = (String, Vec<u32>, String);

impl Client {
    /// The connection, its session of `expiry` seconds in MQTT 5, with a Will on
    /// a topic if one is given, and its CONNACK's body.
    fn connect(
        to: SocketAddr,
        (level, expiry): (u8, u32),
        id: &str,
        will: Option<&str>,
    ) -> (Self, Vec<u8>) {
        let stream = TcpStream::connect(to).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut client = Self {
            stream,
            before: VecDeque::new(),
        };
        let mut body = b"\0\x04MQTT".to_vec();
        // A Will at QoS 1 that is not retained.
        body.extend([level, if will.is_some() { 0x0c } else { 0 }, 0, 0]);
        if level == 5 {
            body.extend([5, 0x11]);
            body.extend(expiry.to_be_bytes());
        }
        body.extend(text(id));
        if let Some(topic) = will {
            body.push(0);
            body.extend(text(topic));
            body.extend(text("will"));
        }
        client.send(0x10, &body);
        let (first, connack) = client.read();
        assert!(
            first == 0x20 && connack[1] == 0,
            "conformance-guard: connected ({connack:02x?})"
        );
        (client, connack)
    }

    fn send(&mut self, first: u8, body: &[u8]) {
        let mut packet = vec![first];
        packet.extend(variable(body.len() as u32));
        packet.extend(body);
        self.stream.write_all(&packet).unwrap();
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let before = self.before.pop_front();
        before.unwrap_or_else(|| self.receive())
    }

    fn receive(&mut self) -> (u8, Vec<u8>) {
        let mut byte = [0];
        let mut next = |stream: &mut TcpStream| {
            let read = stream.read_exact(&mut byte);
            read.unwrap_or_else(|error| panic!("conformance-guard: a packet ({error})"));
            byte[0]
        };
        let first = next(&mut self.stream);
        let (mut length, mut shift) = (0, 0);
        loop {
            let byte = next(&mut self.stream);
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        let mut body = vec![0; length];
        self.stream.read_exact(&mut body).unwrap();
        (first, body)
    }

    /// Subscribes to `filters` at QoS 2 in one packet, with the identifier `id`
    /// if it is not 0. Its options are `options`.
    fn subscribe(&mut self, id: u32, options: u8, filters: &[&str]) {
        let mut body = vec![0, 7];
        if id == 0 {
            body.push(0);
        } else {
            let id = variable(id);
            body.extend([1 + id.len() as u8, 0x0b]);
            body.extend(id);
        }
        for filter in filters {
            body.extend(text(filter));
            body.push(2 | options);
        }
        self.send(0x82, &body);
        let granted = [vec![0, 7, 0], vec![2; filters.len()]].concat();
        assert_eq!(self.read(), (0x90, granted), "conformance-guard: granted");
    }

    /// Publishes `payload` on `topic` at `qos`, and has it acknowledged.
    fn publish(&mut self, qos: u8, retain: bool, topic: &str, payload: &str) {
        let mut body = text(topic);
        if qos != 0 {
            body.extend([0, 9]);
        }
        body.push(0);
        body.extend(payload.as_bytes());
        self.send(0x30 | qos << 1 | u8::from(retain), &body);
        if qos == 1 {
            assert_eq!(self.read().0, 0x40, "conformance-guard: accepted");
        } else if qos == 2 {
            assert_eq!(self.read().0, 0x50, "conformance-guard: accepted");
            self.send(0x62, &[0, 9]);
            assert_eq!(self.read().0, 0x70, "conformance-guard: accepted");
        }
    }

    /// The next publication, acknowledged. It has no property but identifiers.
    fn reads(&mut self) -> Read1 {
        let (first, body) = self.read();
        assert_eq!(first & 0xf0, 0x30, "conformance-guard: a publication");
        let qos = first >> 1 & 3;
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let mut at = topic + if qos == 0 { 0 } else { 2 };
        let properties = number(&body, &mut at) as usize;
        let end = at + properties;
        let mut ids = Vec::new();
        while at < end {
            assert_eq!(body[at], 0x0b, "{body:02x?}");
            at += 1;
            ids.push(number(&body, &mut at));
        }
        ids.sort_unstable();
        if qos != 0 {
            let packet = [body[topic], body[topic + 1]];
            self.send(if qos == 1 { 0x40 } else { 0x50 }, &packet);
            if qos == 2 {
                let released = loop {
                    match self.receive() {
                        (0x62, released) => break released,
                        other => self.before.push_back(other),
                    }
                };
                assert_eq!(released, packet);
                self.send(0x70, &packet);
            }
        }
        let part = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        (part(&body[2..topic]), ids, part(&body[end..]))
    }

    /// The connection ends without its Will.
    fn leaves(mut self) {
        self.send(0xe0, &[]);
        assert_eq!(
            self.stream.read(&mut [0]).unwrap(),
            0,
            "conformance-guard: left"
        );
    }
}

fn text(value: &str) -> Vec<u8> {
    let length = u16::try_from(value.len()).unwrap();
    [&length.to_be_bytes()[..], value.as_bytes()].concat()
}

fn variable(mut left: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    while left > 127 {
        bytes.push((left % 128) as u8 | 0x80);
        left /= 128;
    }
    bytes.push(left as u8);
    bytes
}

fn number(body: &[u8], at: &mut usize) -> u32 {
    let (mut value, mut shift) = (0, 0);
    loop {
        let byte = body[*at];
        *at += 1;
        value |= u32::from(byte & 0x7f) << shift;
        shift += 7;
        if byte < 0x80 {
            return value;
        }
    }
}

fn read(topic: &str, ids: &[u32], payload: &str) -> Read1 {
    (topic.to_owned(), ids.to_vec(), payload.to_owned())
}

/// MQTT-3.3.4-3 and MQTT-3.3.4-4: the only copy that a client gets of a message
/// has the identifier of each of its subscriptions that match and have one, two
/// equal ones twice, whatever the QoS and whether its session is stored. Without
/// any it has none, and so has the copy of another client.
#[test]
fn a_copy_has_the_identifiers_of_all_the_subscriptions_that_match() {
    let broker = Broker::start("volatile");
    for expiry in [HOUR, 0] {
        let connect = |id| Client::connect(broker.address, (5, expiry), id, None).0;
        let mut client = connect("several");
        client.subscribe(1, 0, &["a/#", "b/+"]);
        client.subscribe(LARGEST, 0, &["a/+"]);
        client.subscribe(0, 0, &["a/b", "c"]);
        client.subscribe(1, 0, &["+/b"]);
        let mut same = connect("same");
        same.subscribe(1, 0, &["a/#"]);
        let mut other = connect("other");
        other.subscribe(0, 0, &["#"]);
        let mut publisher = broker.client("publisher");
        for qos in 0..=2 {
            for (topic, ids) in [
                ("a/b", &[1, 1, LARGEST][..]),
                ("a", &[1]),
                ("a/c", &[1, LARGEST]),
                ("c", &[]),
                ("b/b", &[1, 1]),
            ] {
                publisher.publish(qos, false, topic, "x");
                assert_eq!(
                    client.reads(),
                    read(topic, ids, "x"),
                    "conformance-assert: identifiers-of-the-copy (qos {qos}, {expiry} s)"
                );
                if topic.starts_with('a') {
                    assert_eq!(
                        same.reads(),
                        read(topic, &[1], "x"),
                        "conformance-assert: identifiers-of-the-copy (another client)"
                    );
                }
                assert_eq!(
                    other.reads(),
                    read(topic, &[], "x"),
                    "conformance-assert: identifiers-of-the-copy (another client)"
                );
            }
        }
        for client in [client, same, other] {
            client.leaves();
        }
    }
}

/// The CONNACK does not say that Subscription Identifiers are not available
/// (§3.2.2.3.12).
#[test]
fn the_connack_announces_the_identifiers() {
    let broker = Broker::start("volatile");
    let (_, connack) = Client::connect(broker.address, (5, HOUR), "told", None);
    let mut at = 3;
    while at < connack.len() {
        let length = match connack[at] {
            0x29 => {
                assert_eq!(connack[at + 1], 1);
                return;
            }
            0x13 | 0x21 | 0x22 => 2,
            0x11 | 0x27 => 4,
            0x24 | 0x25 | 0x28 | 0x2a => 1,
            other => panic!("property {other:#04x} in {connack:02x?}"),
        };
        at += 1 + length;
    }
}

/// The identifier is that of the subscription: a SUBSCRIBE that replaces it
/// gives another, or none (MQTT-3.8.4-3).
#[test]
fn a_subscription_made_again_has_the_identifier_of_its_last_time() {
    let broker = Broker::start("volatile");
    let mut client = broker.client("again");
    let mut publisher = broker.client("publisher");
    for id in [5, 6, 0, 5] {
        client.subscribe(id, 0, &["a"]);
        for qos in 0..=2 {
            publisher.publish(qos, false, "a", "x");
            let ids: &[u32] = if id == 0 { &[] } else { &[id] };
            assert_eq!(client.reads(), read("a", ids, "x"), "{id}");
        }
    }
}

/// The retained message of a subscription has the identifier of that one alone,
/// and so in the pages of a large replay; a Will has those that match it.
#[test]
fn a_retained_message_and_a_will_have_the_identifiers_too() {
    let broker = Broker::start("volatile");
    let mut publisher = broker.client("publisher");
    // More than a SUBSCRIBE is served by itself.
    let topics: Vec<_> = (0..300).map(|number| format!("r/{number:03}")).collect();
    for topic in &topics {
        publisher.publish(1, true, topic, "kept");
    }
    let mut client = broker.client("late");
    client.subscribe(200, 0, &["r/007"]);
    assert_eq!(client.reads(), read("r/007", &[200], "kept"));
    client.subscribe(300, 0, &["r/+"]);
    for topic in &topics {
        assert_eq!(client.reads(), read(topic, &[300], "kept"));
    }
    client.subscribe(4, 2 << 4, &["w/#"]);
    client.subscribe(3, 2 << 4, &["w/+"]);
    // It closes without a DISCONNECT.
    drop(Client::connect(
        broker.address,
        (5, HOUR),
        "gone",
        Some("w/1"),
    ));
    assert_eq!(client.reads(), read("w/1", &[3, 4], "will"));
}

/// The messages of a client that is away have the identifiers that its
/// subscriptions had when they came, also once the broker was started again;
/// those after have the present ones, which it kept.
#[test]
fn what_waits_for_a_client_keeps_its_identifiers() {
    for mode in ["volatile", "log", "durable"] {
        let mut broker = Broker::start(mode);
        let mut client = broker.client("away");
        client.subscribe(200, 0, &["a/#"]);
        client.subscribe(7, 0, &["a/+"]);
        client.leaves();
        let mut publisher = broker.client("publisher");
        for qos in [1, 2] {
            publisher.publish(qos, false, "a/b", "before");
        }
        broker.starts_again();
        let (mut client, connack) = Client::connect(broker.address, (5, HOUR), "away", None);
        assert_eq!(connack[0], 1, "conformance-guard: session-present ({mode})");
        for _ in 0..2 {
            assert_eq!(client.reads(), read("a/b", &[7, 200], "before"), "{mode}");
        }
        broker
            .client("publisher")
            .publish(1, false, "a/b/c", "after");
        assert_eq!(client.reads(), read("a/b/c", &[200], "after"), "{mode}");
    }
}

/// A client of MQTT 3.1.1 beside another that has identifiers reads the message
/// as it always did.
#[test]
fn an_older_client_reads_no_identifier() {
    let broker = Broker::start("volatile");
    let mut client = broker.client("newer");
    client.subscribe(9, 0, &["a"]);
    let (mut older, _) = Client::connect(broker.address, (4, 0), "older", None);
    older.send(0x82, b"\0\x01\0\x01a\0");
    assert_eq!(older.read(), (0x90, vec![0, 1, 0]));
    broker.client("publisher").publish(1, false, "a", "x");
    assert_eq!(client.reads(), read("a", &[9], "x"));
    assert_eq!(older.read(), (0x30, b"\0\x01ax".to_vec()));
}
