//! The copies that subscriptions give: their Subscription Identifiers (MQTT 5
//! §3.3.2.3.8 and §3.3.4) and the shared subscriptions (§4.8.2), against the real
//! executable over loopback TCP, with bytes written here: for a session that is
//! stored and for one that ends with its connection, and once the broker was
//! started again in each storage mode.
//!
//! Native witnesses of the conformance gate: a message `conformance-guard:
//! <name>` names what must hold before a claim is graded, `conformance-assert:
//! <name>` the claim's own observation. No absence is inferred from a silent
//! read: each publication that must have no identifier is read, and a client that
//! must not get a message gets the next one.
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
            "mqttiumd-subscription-{}-{}",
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
    fn connect(to: SocketAddr, level: (u8, u32), id: &str, will: Option<&str>) -> (Self, Vec<u8>) {
        Self::connect_with(to, level, 0, id, will)
    }

    /// `connect`, whose Connect Flags have those of `flags` too.
    fn connect_with(
        to: SocketAddr,
        (level, expiry): (u8, u32),
        flags: u8,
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
        let of_will = if will.is_some() { 0x0c } else { 0 };
        body.extend([level, flags | of_will, 0, 0]);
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
        self.subscribe_at(2, id, options, filters);
    }

    fn subscribe_at(&mut self, qos: u8, id: u32, options: u8, filters: &[&str]) {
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
            body.push(qos | options);
        }
        self.send(0x82, &body);
        let granted = [vec![0, 7, 0], vec![qos; filters.len()]].concat();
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
        self.reads_at().1
    }

    /// The next publication, acknowledged, and its QoS.
    fn reads_at(&mut self) -> (u8, Read1) {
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
                self.completes(packet);
            }
        }
        let part = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        let read = (part(&body[2..topic]), ids, part(&body[end..]));
        (qos, read)
    }

    /// The PUBREL of `packet` is awaited, and answered.
    fn completes(&mut self, packet: [u8; 2]) {
        let released = loop {
            match self.receive() {
                (0x62, released) => break released,
                other => self.before.push_back(other),
            }
        };
        assert_eq!(released, packet);
        self.send(0x70, &packet);
    }

    /// The payloads of the publications before the one on `end`, with their QoS.
    fn reads_until_the_end(&mut self) -> Vec<(u8, String)> {
        let mut read = Vec::new();
        loop {
            let (qos, (topic, _, payload)) = self.reads_at();
            if topic == "end" {
                return read;
            }
            read.push((qos, payload));
        }
    }

    /// The Packet Identifier of the next packet, a publication at `qos` which is
    /// not acknowledged.
    fn is_sent(&mut self, qos: u8) -> [u8; 2] {
        let (first, body) = self.read();
        assert_eq!(
            first,
            0x30 | qos << 1,
            "conformance-guard: sent ({body:02x?})"
        );
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        [body[topic], body[topic + 1]]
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
/// equal ones twice, whatever the QoS of the message and of each of them, and
/// whether its session is stored. Without
/// any it has none, and so has the copy of another client.
#[test]
fn a_copy_has_the_identifiers_of_all_the_subscriptions_that_match() {
    let broker = Broker::start("volatile");
    for expiry in [HOUR, 0] {
        let connect = |id| Client::connect(broker.address, (5, expiry), id, None).0;
        let mut client = connect("several");
        client.subscribe(1, 0, &["a/#", "b/+"]);
        client.subscribe_at(0, LARGEST, 0, &["a/+"]);
        client.subscribe(0, 0, &["a/b", "c"]);
        client.subscribe_at(1, 1, 0, &["+/b"]);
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

/// The value of the `property` of a CONNACK.
fn announced(broker: &Broker, property: u8) -> Vec<u8> {
    let (_, connack) = Client::connect(broker.address, (5, HOUR), "told", None);
    let mut at = 3;
    while at < connack.len() {
        let length = match connack[at] {
            0x13 | 0x21 | 0x22 => 2,
            0x11 | 0x27 => 4,
            0x24 | 0x25 | 0x28 | 0x29 | 0x2a => 1,
            other => panic!("property {other:#04x} in {connack:02x?}"),
        };
        let value = &connack[at + 1..at + 1 + length];
        if connack[at] == property {
            return value.to_vec();
        }
        at += 1 + length;
    }
    panic!("no property {property:#04x} in {connack:02x?}");
}

/// The CONNACK says that Subscription Identifiers are available (§3.2.2.3.12).
#[test]
fn the_connack_announces_the_identifiers() {
    let broker = Broker::start("volatile");
    assert_eq!(announced(&broker, 0x29), [1]);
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

/// Members of the group `$share/g/work/+` at QoS 2, which subscribe to `end` too.
/// Their sessions are stored.
fn members<const N: usize>(broker: &Broker, ids: [&str; N]) -> [Client; N] {
    members_for(HOUR, broker, ids)
}

/// The same, with sessions of `expiry` seconds.
fn members_for<const N: usize>(expiry: u32, broker: &Broker, ids: [&str; N]) -> [Client; N] {
    ids.map(|id| {
        let (mut member, _) = Client::connect(broker.address, (5, expiry), id, None);
        member.subscribe(0, 0, &["$share/g/work/+", "end"]);
        member
    })
}

/// A message that matches the filter of a group goes to one of its members, each
/// in its turn while they all read. It goes to the other clients that subscribe,
/// and to another group on the same filter, as if there were none. A client of
/// MQTT 3.1.1 may be a member too.
#[test]
fn a_group_gets_one_copy_of_each_message() {
    // The sessions of its members end with their connection, or one of the two, or
    // none.
    for expiry in [[0, 0], [0, HOUR], [HOUR, HOUR]] {
        let broker = Broker::start("volatile");
        let [mut one] = members_for(expiry[0], &broker, ["one"]);
        let [mut two] = members_for(expiry[1], &broker, ["two"]);
        let (mut older, _) = Client::connect(broker.address, (4, 0), "older", None);
        older.send(0x82, b"\0\x01\0\x0f$share/g/work/+\0\0\x03end\0");
        assert_eq!(older.read(), (0x90, vec![0, 1, 0, 0]));
        let mut other_group = broker.client("other group");
        other_group.subscribe(0, 0, &["$share/h/work/+", "end"]);
        let mut alone = broker.client("alone");
        alone.subscribe(0, 0, &["work/#", "end"]);
        let mut publisher = broker.client("publisher");
        for qos in 0..=2 {
            let sent: Vec<_> = (0..6).map(|number| (qos, number.to_string())).collect();
            for (_, payload) in &sent {
                publisher.publish(qos, false, "work/a", payload);
            }
            publisher.publish(qos, false, "end", "");
            assert_eq!(alone.reads_until_the_end(), sent, "{expiry:?}");
            assert_eq!(other_group.reads_until_the_end(), sent, "{expiry:?}");
            let mut read = [one.reads_until_the_end(), two.reads_until_the_end()].concat();
            for _ in 0..2 {
                let (first, body) = older.read();
                assert_eq!((first, &body[..8]), (0x30, &b"\0\x06work/a"[..]));
                read.push((qos, String::from_utf8(body[8..].to_vec()).unwrap()));
            }
            assert_eq!(older.read(), (0x30, b"\0\x03end".to_vec()));
            read.sort();
            assert_eq!(read, sent, "qos {qos}, {expiry:?}");
        }
    }
}

/// MQTT-4.8.2-3: each member gets its copies at the QoS that it was granted, not
/// at that of the message, nor of another member.
#[test]
fn a_member_gets_its_copies_at_its_granted_qos() {
    for expiry in [HOUR, 0] {
        let broker = Broker::start("volatile");
        let mut members = [0, 1, 2].map(|qos| {
            let id = format!("at {qos}");
            let (mut member, _) = Client::connect(broker.address, (5, expiry), &id, None);
            member.subscribe_at(qos, 0, 0, &["$share/g/a", "end"]);
            member
        });
        let mut publisher = broker.client("publisher");
        for sent in 0..=2 {
            for _ in 0..3 {
                publisher.publish(sent, false, "a", "x");
            }
            publisher.publish(sent, false, "end", "");
            for (granted, member) in (0..).zip(&mut members) {
                let read = member.reads_until_the_end();
                assert!(!read.is_empty(), "conformance-guard: a copy for each");
                for (qos, _) in read {
                    assert_eq!(
                        qos,
                        sent.min(granted),
                        "conformance-assert: granted-qos-of-the-member (granted {granted}, sent \
                         {sent}, {expiry} s)"
                    );
                }
            }
        }
    }
}

/// The members `one` and `two` of a group, once `one` was sent the message `x` at
/// QoS 2 with the Packet Identifier `packet`, and closed without a DISCONNECT:
/// before its PUBREC, or once it had the PUBREL.
struct Begun {
    broker: Broker,
    publisher: Client,
    two: Client,
    packet: [u8; 2],
}

impl Begun {
    /// The sessions of both are of `expiry` seconds.
    fn new(expiry: u32, received: bool) -> Self {
        let broker = Broker::start("volatile");
        let mut publisher = broker.client("publisher");
        let [mut one, two] = members_for(expiry, &broker, ["one", "two"]);
        publisher.publish(2, false, "work/a", "x");
        let packet = one.is_sent(2);
        if received {
            one.send(0x50, &packet);
            let released = one.read();
            assert_eq!(released, (0x62, packet.to_vec()), "conformance-guard: sent");
        }
        Self {
            broker,
            publisher,
            two,
            packet,
        }
    }

    /// `one` is back, with these Connect Flags, and `end` is published at QoS 2.
    fn comes_back(&mut self, flags: u8) -> Client {
        let (one, connack) =
            Client::connect_with(self.broker.address, (5, HOUR), flags, "one", None);
        assert_eq!(
            connack[0],
            u8::from(flags == 0),
            "conformance-guard: session"
        );
        self.publisher.publish(2, false, "end", "");
        one
    }

    /// `two`, connected all along, gets nothing but `end`.
    fn two_gets_nothing(&mut self) {
        let read = self.two.reads_until_the_end();
        assert!(
            read.is_empty(),
            "conformance-assert: qos2-message-of-another-member ({read:?})"
        );
    }
}

/// MQTT-4.8.2-4: a member that is back is sent again the QoS 2 PUBLISH that it did
/// not answer, before anything else, and it gets the message once.
#[test]
fn a_member_that_is_back_is_sent_its_qos2_message_again() {
    let mut begun = Begun::new(HOUR, false);
    let packet = begun.packet;
    let mut one = begun.comes_back(0);
    let (first, body) = one.read();
    assert_eq!(
        // Whatever its DUP flag.
        (first & 0xf7, body),
        (0x34, [&text("work/a"), &packet[..], &[0], b"x"].concat()),
        "conformance-assert: qos2-publish-sent-again"
    );
    one.send(0x50, &packet);
    one.completes(packet);
    assert!(one.reads_until_the_end().is_empty());
    begun.two_gets_nothing();
}

/// The same once it had answered the PUBLISH: the PUBREL comes again.
#[test]
fn a_member_that_is_back_is_sent_its_pubrel_again() {
    let mut begun = Begun::new(HOUR, true);
    let packet = begun.packet;
    let mut one = begun.comes_back(0);
    assert_eq!(
        one.read(),
        (0x62, packet.to_vec()),
        "conformance-assert: qos2-pubrel-sent-again"
    );
    one.send(0x70, &packet);
    assert!(one.reads_until_the_end().is_empty());
    begun.two_gets_nothing();
}

/// MQTT-4.8.2-5: when the session of the member ends before it is back, nobody
/// gets the message.
#[test]
fn a_qos2_message_ends_with_the_session_of_its_member() {
    // It ends at the CONNECT that asks for a new one, or with the connection.
    for expiry in [HOUR, 0] {
        for received in [false, true] {
            let mut begun = Begun::new(expiry, received);
            begun.comes_back(2);
            begun.two_gets_nothing();
        }
    }
}

/// What the members of a group read once one of them has refused a message at
/// `qos` with the packet `refusal`: the others at once, and all of them when this
/// one is back. Their sessions are of `expiry` seconds.
fn read_once_refused(expiry: u32, qos: u8, refusal: u8, reason: u8) -> Vec<(u8, String)> {
    let broker = Broker::start("volatile");
    let mut publisher = broker.client("publisher");
    let [mut one, mut two] = members_for(expiry, &broker, ["refuses", "other"]);
    publisher.publish(qos, false, "work/a", "x");
    let [high, low] = one.is_sent(qos);
    one.send(refusal, &[high, low, reason]);
    publisher.publish(qos, false, "end", "");
    let mut read = [one.reads_until_the_end(), two.reads_until_the_end()].concat();
    one.leaves();
    one = if expiry == 0 {
        let [again] = members_for(expiry, &broker, ["refuses"]);
        again
    } else {
        broker.client("refuses")
    };
    publisher.publish(qos, false, "end", "");
    read.extend(one.reads_until_the_end());
    read.extend(two.reads_until_the_end());
    read
}

/// MQTT-4.8.2-6: a message that a member refuses goes to nobody else, nor to this
/// one again.
#[test]
fn a_message_refused_by_a_puback_goes_to_nobody_else() {
    for (expiry, reason) in [(HOUR, 0x80), (0, 0x80), (HOUR, 0x97), (0, 0x97)] {
        let read = read_once_refused(expiry, 1, 0x40, reason);
        assert!(
            read.is_empty(),
            "conformance-assert: refused-by-puback-discarded ({read:?}, {expiry} s, {reason:#x})"
        );
    }
}

/// The same with a PUBREC.
#[test]
fn a_message_refused_by_a_pubrec_goes_to_nobody_else() {
    for (expiry, reason) in [(HOUR, 0x80), (0, 0x80), (HOUR, 0x97), (0, 0x97)] {
        let read = read_once_refused(expiry, 2, 0x50, reason);
        assert!(
            read.is_empty(),
            "conformance-assert: refused-by-pubrec-discarded ({read:?}, {expiry} s, {reason:#x})"
        );
    }
}

/// A member that is away gets nothing while another is connected. Once they are
/// all away, what is stored for one of them waits for it.
#[test]
fn a_connected_member_goes_first() {
    let broker = Broker::start("volatile");
    let [one, mut two] = members(&broker, ["one", "two"]);
    one.leaves();
    let mut publisher = broker.client("publisher");
    for number in 0..4 {
        publisher.publish(1, false, "work/a", &number.to_string());
        assert_eq!(two.reads(), read("work/a", &[], &number.to_string()));
    }
    two.leaves();
    for payload in ["x", "y"] {
        publisher.publish(1, false, "work/a", payload);
    }
    publisher.publish(1, false, "end", "");
    let mut read = Vec::new();
    for id in ["one", "two"] {
        let mut member = broker.client(id);
        let of = member.reads_until_the_end();
        assert_eq!(of.len(), 1, "{id}: {of:?}");
        read.extend(of);
    }
    read.sort();
    assert_eq!(read, [(1, "x".to_owned()), (1, "y".to_owned())]);
}

/// No retained message comes with a shared subscription, whatever its Retain
/// Handling. A group ends with the UNSUBSCRIBE of its last member, which names
/// its whole filter.
#[test]
fn a_shared_subscription_begins_and_ends_without_a_message() {
    let broker = Broker::start("volatile");
    let mut publisher = broker.client("publisher");
    publisher.publish(1, true, "work/a", "kept");
    let [mut member] = members(&broker, ["member"]);
    publisher.publish(1, true, "work/a", "live");
    assert_eq!(member.reads(), read("work/a", &[], "live"));
    for (filter, code) in [
        ("work/+", 0x11),
        ("$share/g/work/+", 0),
        ("$share/g/work/+", 0x11),
    ] {
        member.send(0xa2, &[&[0, 8, 0][..], &text(filter)].concat());
        assert_eq!(member.read(), (0xb0, vec![0, 8, 0, code]), "{filter}");
    }
    publisher.publish(1, false, "work/a", "after");
    publisher.publish(1, false, "end", "");
    assert!(member.reads_until_the_end().is_empty());
}

/// A client with three subscriptions for one message: its own, with the
/// identifier 7, and as the only member of two groups, one with 300.
fn three_times(broker: &Broker, expiry: u32, id: &str) -> Client {
    let (mut client, _) = Client::connect(broker.address, (5, expiry), id, None);
    client.subscribe(7, 0, &["+"]);
    client.subscribe(300, 0, &["$share/g/t"]);
    client.subscribe(0, 0, &["$share/h/#"]);
    client
}

/// The identifiers of the next three copies, which are of `payload`.
fn three_copies(client: &mut Client, payload: &str) -> [Vec<u32>; 3] {
    let mut ids = [(); 3].map(|()| {
        let (topic, ids, read) = client.reads();
        assert_eq!((&topic[..], &read[..]), ("t", payload));
        ids
    });
    ids.sort();
    ids
}

/// MQTT-3.3.4-5: a client gets a copy for its own subscriptions, and one for each
/// group that chose it. Each has the identifiers of its subscriptions alone.
#[test]
fn each_copy_of_a_client_has_its_own_identifiers() {
    for expiry in [HOUR, 0] {
        let broker = Broker::start("volatile");
        let mut client = three_times(&broker, expiry, "three");
        let mut publisher = broker.client("publisher");
        for qos in 0..=2 {
            for retain in [false, true] {
                let payload = format!("{qos} {retain}");
                publisher.publish(qos, retain, "t", &payload);
                assert_eq!(
                    three_copies(&mut client, &payload),
                    [vec![], vec![7], vec![300]],
                    "conformance-assert: identifiers-of-each-copy (qos {qos}, retain {retain}, \
                     {expiry} s)"
                );
            }
        }
        // It closes without a DISCONNECT.
        drop(Client::connect(
            broker.address,
            (5, HOUR),
            "gone",
            Some("t"),
        ));
        assert_eq!(
            three_copies(&mut client, "will"),
            [vec![], vec![7], vec![300]]
        );
    }
}

/// So have the copies that are stored for a client, once the broker was started
/// again. It still knows the groups then.
#[test]
fn the_stored_copies_of_a_client_have_their_own_identifiers() {
    for mode in ["volatile", "log", "durable"] {
        let mut broker = Broker::start(mode);
        three_times(&broker, HOUR, "away").leaves();
        broker.client("publisher").publish(1, false, "t", "before");
        broker.starts_again();
        let mut client = broker.client("away");
        let mut publisher = broker.client("publisher");
        for payload in ["before", "after"] {
            if payload == "after" {
                publisher.publish(1, false, "t", payload);
            }
            let copies = three_copies(&mut client, payload);
            assert_eq!(copies, [vec![], vec![7], vec![300]], "{mode}, {payload}");
        }
    }
}

/// The CONNACK says that shared subscriptions are available (§3.2.2.3.13).
#[test]
fn the_connack_announces_the_shared_subscriptions() {
    let broker = Broker::start("volatile");
    assert_eq!(announced(&broker, 0x2a), [1]);
}
