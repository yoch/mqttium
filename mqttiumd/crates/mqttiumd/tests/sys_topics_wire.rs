//! The topics that the broker publishes about itself (`$SYS`, `sys_interval`),
//! read on the wire: their figures against what these clients sent and read,
//! who may read them, and a broker that has none.
#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(20);

struct Broker {
    child: Child,
    addr: SocketAddr,
}

impl Broker {
    fn start(dir: &Path, settings: &str, options: &[&str]) -> Self {
        let conf = dir.join("mosquitto.conf");
        let journal = dir.join("events.jsonl");
        std::fs::write(
            &conf,
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest file {}\n{settings}",
                journal.display()
            ),
        )
        .unwrap();
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .args(options)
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
            .and_then(|line| line.split_whitespace().next())
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .parse()
            .unwrap();
        Self { child, addr }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let name = format!("mqttiumd-sys-{name}-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// An MQTT 3.1.1 client, with the count of what it sent and read.
struct Client {
    stream: TcpStream,
    sent: [u64; 2],
    read: [u64; 2],
}

impl Client {
    fn connect(addr: SocketAddr, id: &str) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        let mut client = Self {
            stream,
            sent: [0; 2],
            read: [0; 2],
        };
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60];
        push(&mut body, id);
        client.send(0x10, &body);
        assert_eq!(client.packet(PATIENCE), Some((0x20, vec![0, 0])));
        client
    }

    fn send(&mut self, first: u8, body: &[u8]) {
        let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
        assert!(body.len() < 128);
        packet.extend_from_slice(body);
        self.stream.write_all(&packet).unwrap();
        self.sent[0] += 1;
        self.sent[1] += packet.len() as u64;
    }

    fn subscribe(&mut self, filter: &str) {
        let mut body = vec![0, 1];
        push(&mut body, filter);
        body.push(0);
        self.send(0x82, &body);
        assert_eq!(self.packet(PATIENCE), Some((0x90, vec![0, 1, 0])));
    }

    /// The next packet, if it comes in `time`.
    fn packet(&mut self, time: Duration) -> Option<(u8, Vec<u8>)> {
        let mut first = [0u8; 2];
        self.stream.set_read_timeout(Some(time)).unwrap();
        self.stream.peek(&mut first[..1]).ok()?;
        self.stream.set_read_timeout(Some(PATIENCE)).unwrap();
        self.stream.read_exact(&mut first).unwrap();
        let (mut length, mut head) = (usize::from(first[1] & 127), 2);
        if first[1] >= 128 {
            let mut more = [0];
            self.stream.read_exact(&mut more).unwrap();
            assert!(more[0] < 128, "at most 16 KiB");
            (length, head) = (length + usize::from(more[0]) * 128, 3);
        }
        let mut body = vec![0; length];
        self.stream.read_exact(&mut body).unwrap();
        self.read[0] += 1;
        self.read[1] += head + body.len() as u64;
        Some((first[0], body))
    }

    /// The next message, if it comes in `time`: its RETAIN bit, the end of its
    /// topic and its value.
    fn value(&mut self, time: Duration) -> Option<(bool, String, String)> {
        let (first, body) = self.packet(time)?;
        assert_eq!(first & 0xfe, 0x30, "a PUBLISH at QoS 0");
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        let name = text(&body[2..topic]);
        let name = name.strip_prefix("$SYS/broker/").unwrap_or(&name);
        Some((first & 1 == 1, name.to_owned(), text(&body[topic..])))
    }
}

fn push(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(&u16::try_from(text.len()).unwrap().to_be_bytes());
    body.extend_from_slice(text.as_bytes());
}

/// The values say what these clients did: every packet and byte that was sent
/// to the broker, those it sent, and the messages among them.
fn the_figures(name: &str, storage: &str) {
    let dir = Dir::new(name);
    let settings = storage.replace("DIR", dir.0.to_str().unwrap());
    let broker = Broker::start(&dir.0, &format!("sys_interval 1\n{settings}\n"), &[]);
    let mut reader = Client::connect(broker.addr, "reader");
    reader.subscribe("t");
    let mut publisher = Client::connect(broker.addr, "publisher");
    let mut body = Vec::new();
    push(&mut body, "t");
    body.extend_from_slice(&[b'x'; 100]);
    for retain in [0, 0, 1, 0, 0] {
        publisher.send(0x30 | retain, &body);
    }
    for _ in 0..5 {
        reader.value(PATIENCE).expect("the message");
    }
    let mut watcher = Client::connect(broker.addr, "watcher");
    watcher.subscribe("$SYS/#");
    let mut values = BTreeMap::new();
    for _ in 0..51 {
        let (retain, name, value) = watcher.value(PATIENCE).expect("a present value");
        assert!(retain, "{name}");
        assert!(values.insert(name, value).is_none());
    }
    assert_eq!(
        values["version"],
        concat!("mqttiumd version ", env!("CARGO_PKG_VERSION"))
    );
    let sent = |of: usize| [&reader, &publisher, &watcher].map(|client| client.sent[of]);
    let received: [u64; 2] = [0, 1].map(|of| sent(of).iter().sum());
    let expected = [
        ("messages/received", received[0]),
        ("bytes/received", received[1]),
        ("publish/messages/received", 5),
        ("publish/bytes/received", 500),
        ("publish/messages/dropped", 0),
        ("connections/socket/count", 3),
        ("clients/total", 3),
        ("clients/maximum", 3),
        ("clients/connected", 3),
        ("clients/disconnected", 0),
        ("subscriptions/count", 2),
        ("retained messages/count", 1),
        ("messages/stored", 1),
        ("store/messages/bytes", 100),
    ];
    // Until a reading that followed the last packet.
    let mut uptimes = Vec::new();
    let mut last = [0; 2];
    let deadline = Instant::now() + PATIENCE;
    while uptimes.len() < 3 {
        assert!(Instant::now() < deadline, "{values:?}");
        let before = watcher.read;
        let (retain, name, value) = watcher.value(PATIENCE).expect("a new value");
        assert!(!retain, "{name}");
        if name == "uptime" {
            uptimes.push(value.split(' ').next().unwrap().parse::<u64>().unwrap());
            last = before;
        }
        values.insert(name, value);
    }
    let figure = |name: &str| values[name].parse::<u64>().unwrap();
    for (name, value) in expected {
        assert_eq!(figure(name), value, "{name}");
    }
    assert!(uptimes.windows(2).all(|two| two[0] < two[1]), "{uptimes:?}");
    // The packets sent before the last reading: at least what the two others
    // read, and this one before the values of the reading before.
    let read = [0, 1].map(|of| reader.read[of] + publisher.read[of]);
    assert!(figure("messages/sent") > read[0], "{values:?}");
    assert!(figure("bytes/sent") > read[1], "{values:?}");
    assert!(figure("messages/sent") <= read[0] + last[0], "{values:?}");
    assert!(figure("publish/bytes/sent") > 500, "{values:?}");
    let load: f64 = values["load/publish/received/1min"].parse().unwrap();
    assert!(load > 0.0, "{values:?}");
}

#[test]
fn the_figures_are_those_of_the_wire_in_memory() {
    the_figures("memory", "persistence false");
}

#[test]
fn the_figures_are_those_of_the_wire_with_a_store() {
    the_figures("store", "persistence true\npersistence_location DIR/");
}

/// The access rules say who reads which topic; `#` gives none of them
/// (MQTT-4.7.2-1).
#[test]
fn a_client_reads_the_topics_it_may() {
    let dir = Dir::new("access");
    let rules = dir.0.join("rules");
    std::fs::write(&rules, "topic read $SYS/broker/uptime\ntopic read #\n").unwrap();
    let settings = format!(
        "sys_interval 1\npersistence false\nacl_file {}\n",
        rules.display()
    );
    for options in [&[][..], &["--delivery-shards", "2"]] {
        let broker = Broker::start(&dir.0, &settings, options);
        let mut wild = Client::connect(broker.addr, "wild");
        wild.subscribe("#");
        let mut reader = Client::connect(broker.addr, "reader");
        reader.subscribe("$SYS/#");
        for retain in [true, false, false] {
            let read = reader.value(PATIENCE).expect("the uptime");
            assert_eq!((read.0, read.1.as_str()), (retain, "uptime"), "{options:?}");
        }
        assert_eq!(wild.packet(Duration::from_millis(10)), None);
    }
}

#[test]
fn a_broker_without_an_interval_has_no_topics() {
    let dir = Dir::new("off");
    let broker = Broker::start(&dir.0, "sys_interval 0\npersistence false\n", &[]);
    let mut reader = Client::connect(broker.addr, "reader");
    reader.subscribe("$SYS/#");
    assert_eq!(reader.packet(Duration::from_millis(500)), None);
}

/// `log_dest topic`: a client reads on its topic each record of the broker's
/// life, as the file has it, and none for the messages sent, its own among them:
/// it would be sent them without end.
#[test]
fn the_records_of_the_journal_are_published() {
    for shards in ["", "mqttiumd_delivery_shards 1\n"] {
        let dir = Dir::new(if shards.is_empty() {
            "log"
        } else {
            "log-shards"
        });
        let settings = format!("log_dest topic\nlog_type all\nsys_interval 0\n{shards}");
        let broker = Broker::start(&dir.0, &settings, &[]);
        let mut watcher = Client::connect(broker.addr, "watcher");
        watcher.subscribe("$SYS/broker/log/#");
        drop(Client::connect(broker.addr, "visitor"));
        let mut read = Vec::new();
        while let Some((retain, topic, line)) = watcher.value(Duration::from_secs(2)) {
            assert!(!retain, "{line}");
            assert!(read.len() < 100, "without end: {line}");
            read.push((topic, line));
        }
        let file = std::fs::read_to_string(dir.0.join("events.jsonl")).unwrap();
        for kind in ["connection_opened", "connection_closed"] {
            let of_kind = format!("\"kind\":\"{kind}\"");
            let known =
                (read.iter()).any(|(topic, line)| topic == "log/I" && line.contains(&of_kind));
            assert!(known, "{kind}: {read:?}");
        }
        for (_, line) in &read {
            assert!(file.lines().any(|filed| filed == line), "{line}");
        }
    }
}
