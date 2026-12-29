//! The Topic Aliases of what a client publishes (MQTT 5 §3.3.2.3.4), against
//! the real executable over loopback TCP, with bytes written here. A
//! subscriber always reads the whole topic: an alias ends at the broker.
//!
//! Native witnesses of the conformance gate: a message `conformance-guard:
//! <name>` names what must hold before a claim is graded, `conformance-assert:
//! <name>` the claim's own observation. No refusal is inferred from a silent
//! read: each packet is a publication at QoS 1, which a broker that accepts it
//! answers at once.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

const OPEN: &str = "listener 0 127.0.0.1\nallow_anonymous true\n";

struct Broker {
    child: Child,
    listeners: Vec<SocketAddr>,
    dir: PathBuf,
}

impl Broker {
    /// With the listeners of `conf`, in order.
    fn start(conf: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-topic-alias-wire-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("mosquitto.conf");
        let events = dir.join("events.jsonl");
        let common = "persistence false\nlog_dest file";
        std::fs::write(&file, format!("{conf}{common} {}\n", events.display())).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", file.to_str().unwrap()])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        said.read_line(&mut line).unwrap();
        assert!(line.starts_with("mqttiumd ready "), "{line:?}");
        let listeners = (0..conf.matches("listener ").count())
            .map(|_| {
                line.clear();
                said.read_line(&mut line).unwrap();
                let rest = line.strip_prefix("mqttiumd listener ").unwrap();
                rest.split(": ").next().unwrap().parse().unwrap()
            })
            .collect();
        // Its pipe stays read.
        std::thread::spawn(move || std::io::copy(&mut said, &mut std::io::sink()));
        Self {
            child,
            listeners,
            dir,
        }
    }

    fn client(&self, id: &str) -> Client {
        Client::connect(self.listeners[0], id, true).0
    }

    /// A subscriber of every topic at QoS 0.
    fn reader(&self) -> Client {
        let mut reader = self.client("reader");
        reader.send(0x82, b"\0\x01\0\0\x01#\0");
        assert_eq!(reader.read(), Some((0x90, vec![0, 1, 0, 0])));
        reader
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Client(TcpStream);

impl Client {
    /// The connection, a session of an hour, and its CONNACK's body.
    fn connect(to: SocketAddr, id: &str, clean: bool) -> (Self, Vec<u8>) {
        let stream = TcpStream::connect(to).unwrap();
        let limit = Some(Duration::from_secs(5));
        stream.set_read_timeout(limit).unwrap();
        let mut client = Self(stream);
        let mut body = b"\0\x04MQTT\x05".to_vec();
        body.push(u8::from(clean) << 1);
        body.extend(b"\0\0\x05\x11\0\0\x0e\x10");
        body.extend(text(id));
        client.send(0x10, &body);
        let (first, connack) = client.read().expect("a CONNACK");
        assert!(
            first == 0x20 && connack[1] == 0,
            "conformance-guard: connected ({connack:02x?})"
        );
        (client, connack)
    }

    /// A write that a closed connection refuses is not an error here.
    fn send(&mut self, first: u8, body: &[u8]) {
        let mut packet = vec![first];
        let mut left = body.len();
        while left > 127 {
            packet.push((left % 128) as u8 | 0x80);
            left /= 128;
        }
        packet.push(left as u8);
        packet.extend(body);
        let _ = self.0.write_all(&packet);
    }

    /// The next packet, or nothing once the broker has closed.
    fn read(&mut self) -> Option<(u8, Vec<u8>)> {
        let mut byte = [0];
        let mut next = |stream: &mut TcpStream| match stream.read_exact(&mut byte) {
            Ok(()) => Some(byte[0]),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                panic!("conformance-guard: read-decided (no packet and no close in 5 s)")
            }
            Err(_) => None,
        };
        let first = next(&mut self.0)?;
        let (mut length, mut shift) = (0, 0);
        loop {
            let byte = next(&mut self.0)?;
            length |= usize::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        let mut body = vec![0; length];
        self.0.read_exact(&mut body).ok()?;
        Some((first, body))
    }

    /// Publishes `payload` at `qos` on `topic`, with `alias` if there is one.
    fn publish(&mut self, qos: u8, topic: &str, alias: Option<u16>, payload: &str) {
        let mut body = text(topic);
        if qos != 0 {
            body.extend([0, 9]);
        }
        match alias {
            Some(alias) => {
                body.extend([3, 0x23]);
                body.extend(alias.to_be_bytes());
            }
            None => body.push(0),
        }
        body.extend(payload.as_bytes());
        self.send(0x30 | qos << 1, &body);
    }

    /// What the broker answers to that publication at QoS 1: nothing when it
    /// accepts it, or the reason of its DISCONNECT.
    fn refusal(&mut self, topic: &str, alias: Option<u16>) -> Option<u8> {
        self.publish(1, topic, alias, "x");
        match self.read() {
            Some((0x40, _)) => None,
            Some((0xe0, body)) => {
                assert_eq!(self.read(), None, "it closes");
                Some(body[0])
            }
            other => panic!("neither accepted nor refused: {other:02x?}"),
        }
    }

    /// The topic and the payload of the next publication, which has no
    /// property.
    fn reads(&mut self) -> (String, String) {
        let (first, body) = self.read().expect("a publication");
        assert_eq!(first, 0x30, "{body:02x?}");
        let end = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        assert_eq!(body[end], 0, "no property: {body:02x?}");
        let part = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        (part(&body[2..end]), part(&body[end + 1..]))
    }
}

fn text(value: &str) -> Vec<u8> {
    let length = u16::try_from(value.len()).unwrap();
    [&length.to_be_bytes()[..], value.as_bytes()].concat()
}

/// The Topic Alias Maximum of a CONNACK; none means 0.
fn announced(connack: &[u8]) -> u16 {
    let mut at = 3;
    while at < connack.len() {
        let length = match connack[at] {
            0x22 => return u16::from_be_bytes([connack[at + 1], connack[at + 2]]),
            0x13 | 0x21 => 2,
            0x11 | 0x27 => 4,
            0x24 | 0x25 | 0x28 | 0x29 | 0x2a => 1,
            other => panic!("property {other:#04x} in {connack:02x?}"),
        };
        at += 1 + length;
    }
    0
}

fn pair(topic: &str, payload: &str) -> (String, String) {
    (topic.to_owned(), payload.to_owned())
}

/// MQTT-3.3.2-12: every alias from 1 to the maximum of the CONNACK, given at
/// each QoS, then used alone. As in Mosquitto it is 10 without
/// `max_topic_alias`.
#[test]
fn every_alias_up_to_the_maximum_announced_is_accepted() {
    // 300 topics of each of 4,096 clients would take too much memory.
    let more = "max_topic_alias 300\nglobal_max_clients 16\n";
    for (conf, maximum) in [("", 10), (more, 300)] {
        let broker = Broker::start(&format!("{OPEN}{conf}"));
        let mut reader = broker.reader();
        let (mut client, connack) = Client::connect(broker.listeners[0], "all", true);
        let told = announced(&connack);
        assert_eq!(told, maximum, "conformance-guard: aliases-announced");
        for alias in 1..=told {
            let name = format!("alias/{alias}");
            for topic in [&*name, ""] {
                let qos = (alias % 3) as u8;
                client.publish(qos, topic, Some(alias), "x");
                let answer = [None, Some(0x40), Some(0x50)][usize::from(qos)];
                if let Some(answer) = answer {
                    let (first, body) = client.read().expect("conformance-assert: alias-accepted");
                    assert!(
                        first == answer && body.get(2).is_none_or(|&reason| reason < 0x80),
                        "conformance-assert: alias-accepted ({alias}: {first:#04x} {body:02x?})"
                    );
                }
                if qos == 2 {
                    client.send(0x62, &[0, 9]);
                    assert_eq!(client.read(), Some((0x70, vec![0, 9])));
                }
                assert_eq!(
                    reader.reads(),
                    pair(&name, "x"),
                    "conformance-assert: alias-accepted ({alias})"
                );
            }
        }
    }
}

/// A Topic Name beside an alias that has one replaces it.
#[test]
fn an_alias_given_again_names_its_new_topic() {
    let broker = Broker::start(OPEN);
    let mut reader = broker.reader();
    let mut client = broker.client("again");
    for (topic, alias) in [
        ("a", Some(1)),
        ("b", Some(2)),
        ("", Some(1)),
        ("c", Some(1)),
        ("", Some(1)),
        ("", Some(2)),
        ("d", None),
        ("", Some(1)),
    ] {
        client.publish(0, topic, alias, "x");
    }
    for topic in ["a", "b", "a", "c", "c", "b", "d", "c"] {
        assert_eq!(reader.reads(), pair(topic, "x"));
    }
}

/// MQTT-3.3.2-7: the aliases of a connection are neither those of the next
/// one of its session, whether it left or was taken over, nor those of
/// another client.
#[test]
fn an_alias_ends_with_its_connection() {
    let broker = Broker::start(OPEN);
    let mut reader = broker.reader();
    let to = broker.listeners[0];
    for leaves in [true, false] {
        let (mut first, _) = Client::connect(to, "kept", false);
        assert_eq!(first.refusal("mine", Some(1)), None);
        assert_eq!(first.refusal("", Some(1)), None);
        let mut other = broker.client("other");
        for _ in 0..2 {
            let read = reader.reads();
            assert_eq!(read, pair("mine", "x"), "conformance-guard: alias-in-use");
        }
        if leaves {
            first.send(0xe0, &[]);
            assert_eq!(first.read(), None);
        }
        let (mut next, connack) = Client::connect(to, "kept", false);
        assert_eq!(connack[0], 1, "conformance-guard: session-present");
        for (who, client) in [("the next connection", &mut next), ("another", &mut other)] {
            assert_eq!(
                client.refusal("", Some(1)),
                Some(0x82),
                "conformance-assert: alias-not-carried-forward ({who})"
            );
        }
        // Nothing of the two is delivered.
        broker.client("last").publish(0, "last", None, "x");
        assert_eq!(
            reader.reads(),
            pair("last", "x"),
            "conformance-assert: alias-not-carried-forward"
        );
    }
}

/// An alias that is 0, over the maximum or that names nothing ends the
/// connection, with the reason that says it; so does a Topic Name that is not
/// valid, whose alias names nothing.
#[test]
fn an_alias_that_names_nothing_is_refused() {
    let broker = Broker::start(OPEN);
    let mut reader = broker.reader();
    for (topic, alias, reason) in [
        ("a", Some(0), 0x94),
        ("a", Some(11), 0x94),
        ("", Some(11), 0x94),
        ("", Some(u16::MAX), 0x94),
        ("", Some(10), 0x82),
        ("", None, 0x82),
        ("a/+", Some(1), 0x90),
    ] {
        let mut client = broker.client("refused");
        assert_eq!(client.refusal("before", Some(9)), None);
        assert_eq!(
            client.refusal(topic, alias),
            Some(reason),
            "{topic:?} {alias:?}"
        );
        assert_eq!(reader.reads(), pair("before", "x"));
    }
}

/// `max_topic_alias` is of the listener that it follows. 0 allows none.
#[test]
fn each_listener_has_its_maximum() {
    let broker = Broker::start(&format!(
        "{OPEN}max_topic_alias 0\nlistener 0 127.0.0.1\nmax_topic_alias 2\n"
    ));
    assert_eq!(broker.listeners.len(), 2);
    for (to, maximum) in broker.listeners.iter().zip([0, 2]) {
        for alias in 1..=3 {
            let (mut client, connack) = Client::connect(*to, "either", true);
            assert_eq!(announced(&connack), maximum);
            let refused = (alias > maximum).then_some(0x94);
            assert_eq!(
                client.refusal("a", Some(alias)),
                refused,
                "{alias} of {maximum}"
            );
        }
    }
}

/// The message that the broker refuses for its size, and answers, has given
/// its alias all the same.
#[test]
fn a_message_that_is_refused_gives_its_alias() {
    let broker = Broker::start(&format!("{OPEN}message_size_limit 2\n"));
    let mut reader = broker.reader();
    let mut client = broker.client("large");
    client.publish(1, "large", Some(1), "xxx");
    assert_eq!(client.read(), Some((0x40, vec![0, 9, 0x97])));
    assert_eq!(client.refusal("", Some(1)), None);
    assert_eq!(reader.reads(), pair("large", "x"));
}

/// Aliases that could take more than an eighth of the memory refuse the start,
/// and the refusal names the setting.
#[test]
fn aliases_that_the_memory_has_no_room_for_refuse_the_start() {
    let dir =
        std::env::temp_dir().join(format!("mqttiumd-topic-alias-room-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("mosquitto.conf");
    // 65,535 topics of 65,535 bytes for each of 100,000 clients: 859 TB.
    let conf = "persistence false\nmax_topic_alias 65535\nmqttiumd_max_topic_bytes 65535\n\
                global_max_clients 100000\nlog_dest none\n";
    std::fs::write(&file, format!("{OPEN}{conf}")).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", file.to_str().unwrap()])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{said}");
    for word in ["topic_aliases_over_memory", "max_topic_alias"] {
        assert!(said.contains(word), "{word}: {said}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
