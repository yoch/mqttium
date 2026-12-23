//! Clients that take almost nothing of what the broker writes to them, beside
//! one that reads, over loopback TCP against the real executable, with a
//! minimal MQTT 3.1.1 client written here. The messages on their way out have
//! a small room (`mqttiumd_transit_messages_limit`): a client that takes
//! nothing keeps it for 60 s, unless the message of another needs it.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The store and the delivery shards of each run.
const RUNS: [(&str, &str); 4] = [
    ("durable", "0"),
    ("log", "0"),
    ("durable", "2"),
    ("log", "2"),
];

/// The longest message of the broker, longer than the room divided by nine.
const LONG: usize = 1 << 20;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// The messages loaded from the store have 8 MiB.
    fn start((storage, shards): (&str, &str)) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-slow-client-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let conf = dir.join("mosquitto.conf");
        std::fs::write(&conf, "mqttiumd_transit_messages_limit 24M\n").unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(more) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(more.split_whitespace());
        }
        let mut child = command
            .arg("-c")
            .arg(&conf)
            .arg("--db")
            .arg(dir.join("store.sqlite"))
            .args(["--storage-mode", storage, "--delivery-shards", shards])
            .args(["--listen", "127.0.0.1:0", "--event-level", "audit"])
            .arg("--events")
            .arg(dir.join("events.jsonl"))
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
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

    /// How many connections its journal says were closed for `code`.
    fn closed(&self, code: &str) -> usize {
        let code = format!("\"{code}\"");
        journal::journal_file_text(self.dir.join("events.jsonl"))
            .lines()
            .filter(|line| line.contains(&code))
            .count()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut rest = body.len();
    loop {
        let byte = (rest % 128) as u8;
        rest /= 128;
        out.push(if rest > 0 { byte | 0x80 } else { byte });
        if rest == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn text(value: &str) -> Vec<u8> {
    let mut out = (value.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(value.as_bytes());
    out
}

struct Client(TcpStream);

impl Client {
    fn connect(broker: &Broker, id: &str) -> Self {
        let stream = TcpStream::connect(broker.addr).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = Self(stream);
        let connect = [b"\0\x04MQTT\x04\x02\0\0".to_vec(), text(id)].concat();
        client.send(0x10, &connect);
        assert_eq!(client.expect(0x20), [0, 0]);
        client
    }

    fn send(&mut self, first: u8, body: &[u8]) {
        self.0.write_all(&packet(first, body)).unwrap();
    }

    fn read(&mut self) -> std::io::Result<(u8, Vec<u8>)> {
        let mut byte = [0];
        self.0.read_exact(&mut byte)?;
        let first = byte[0];
        let (mut length, mut shift) = (0, 0);
        loop {
            self.0.read_exact(&mut byte)?;
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0; length];
        self.0.read_exact(&mut body)?;
        Ok((first, body))
    }

    /// The body of the next packet, of the type of `first`.
    fn expect(&mut self, first: u8) -> Vec<u8> {
        let (got, body) = self.read().unwrap();
        assert_eq!(got & 0xf0, first & 0xf0);
        body
    }

    fn subscribe(&mut self, topic: &str) {
        self.send(0x82, &[b"\0\x01".to_vec(), text(topic), vec![1]].concat());
        assert_eq!(self.expect(0x90), [0, 1, 1]);
    }

    fn publish(&mut self, id: u16, topic: &str, payload: &[u8]) {
        let body = [&text(topic)[..], &id.to_be_bytes(), payload].concat();
        self.send(0x32, &body);
        assert_eq!(self.expect(0x40), id.to_be_bytes());
    }

    /// The payload of the next QoS 1 message, on `topic`, acknowledged.
    fn next_message(&mut self, topic: &str) -> Vec<u8> {
        let body = self.expect(0x30);
        let (head, rest) = body.split_at(2 + topic.len());
        assert_eq!(head, text(topic));
        self.send(0x40, &rest[..2]);
        rest[2..].to_vec()
    }
}

/// Clients that take a byte per second, each with messages of 1 MiB, hold more
/// than the room: one that reads still gets each of its messages at once.
#[test]
fn a_client_that_reads_is_served_beside_those_that_do_not() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut slow: Vec<_> = (0..24)
            .map(|index| Client::connect(&broker, &format!("slow-{index}")))
            .collect();
        for client in &mut slow {
            client.subscribe("slow");
            let brief = Some(Duration::from_millis(1));
            client.0.set_read_timeout(brief).unwrap();
        }
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("fast");
        std::thread::spawn(move || {
            loop {
                for client in &mut slow {
                    let _ = client.0.read(&mut [0]);
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
        let mut publisher = Client::connect(&broker, "publisher");
        let long = vec![b's'; LONG];
        for id in 1..=8 {
            publisher.publish(id, "slow", &long);
        }
        for id in 9..=20 {
            let sent = Instant::now();
            publisher.publish(id, "fast", &id.to_be_bytes());
            assert_eq!(reader.next_message("fast"), id.to_be_bytes());
            // The write limit alone would take 60 s.
            let took = sent.elapsed();
            assert!(took < Duration::from_secs(2), "{run:?}, {id}: {took:?}");
        }
        assert!(broker.closed("write_room_needed") > 0, "{run:?}");
        assert_eq!(broker.closed("write_timeout"), 0, "{run:?}");
    }
}

/// Nobody needs the room of a client that takes nothing for a while: it is not
/// closed, and gets all its messages.
#[test]
fn a_slow_client_alone_is_not_closed() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut slow = Client::connect(&broker, "slow");
        slow.subscribe("slow");
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("fast");
        let mut publisher = Client::connect(&broker, "publisher");
        let long = vec![b's'; LONG];
        for id in 1..=8 {
            publisher.publish(id, "slow", &long);
        }
        for id in 9..=20 {
            publisher.publish(id, "fast", &id.to_be_bytes());
            assert_eq!(reader.next_message("fast"), id.to_be_bytes());
            std::thread::sleep(Duration::from_millis(100));
        }
        for _ in 0..8 {
            assert!(slow.next_message("slow") == long, "{run:?}");
        }
        assert_eq!(broker.closed("write_room_needed"), 0, "{run:?}");
        assert_eq!(broker.closed("write_timeout"), 0, "{run:?}");
    }
}
