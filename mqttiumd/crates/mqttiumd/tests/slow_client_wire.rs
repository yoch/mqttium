//! Clients that take almost nothing of what the broker writes to them, beside
//! one that reads, over loopback TCP against the real executable, with a
//! minimal MQTT 3.1.1 client written here. The messages on their way out have
//! a small room (`mqttiumd_transit_messages_limit`): a client that takes
//! nothing keeps it for 60 s, or for 2 s once the message of another needs it.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use socket2::{Domain, Socket, Type};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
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

/// Those of the messages published at QoS 0, which no store keeps.
const QOS0_RUNS: [(&str, &str); 2] = [("durable", "0"), ("durable", "2")];

/// The longest message of the broker, longer than the room divided by nine.
const LONG: usize = 1 << 20;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// The messages loaded from the store have 8 MiB, the live ones at QoS 0
    /// as much, or 4 MiB in each of two delivery shards.
    fn start(run: (&str, &str)) -> Self {
        Self::start_with(run, "24M", 5)
    }

    /// One whose messages on their way out have `room`, and which waits
    /// `credit` seconds for what holds a publication back.
    fn start_with((storage, shards): (&str, &str), room: &str, credit: u8) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-slow-client-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let conf = dir.join("mosquitto.conf");
        let settings =
            format!("mqttiumd_transit_messages_limit {room}\nmqttiumd_credit_timeout {credit}\n");
        std::fs::write(&conf, settings).unwrap();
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
            // A build with `test-hooks` serves 16 where nothing says how many.
            .args(["--max-connections", "128"])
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

    /// How many connections its journal, which follows by a moment, says were
    /// closed for `write_room_needed`: `least`, or more.
    fn closes_for_room(&self, least: usize) -> usize {
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            let closed = self.closed("write_room_needed");
            if closed >= least || Instant::now() > end {
                return closed;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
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

/// An empty list of properties, which MQTT 3.1.1 does not have.
fn no_properties(version: u8) -> Vec<u8> {
    vec![0; usize::from(version == 5)]
}

struct Client(TcpStream);

impl Client {
    fn connect(broker: &Broker, id: &str) -> Self {
        Self::opened(TcpStream::connect(broker.addr).unwrap(), id)
    }

    /// One for which the two systems keep little of what it does not read, as
    /// on a network: loopback has segments of 64 KiB, and buffers to match.
    fn narrow(broker: &Broker, id: &str) -> Self {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(16 << 10).unwrap();
        socket.set_tcp_mss(1_448).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        Self::opened(socket.into(), id)
    }

    fn opened(stream: TcpStream, id: &str) -> Self {
        Self::opened_as(4, stream, id)
    }

    fn opened_as(version: u8, stream: TcpStream, id: &str) -> Self {
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = Self(stream);
        let head = [&b"\0\x04MQTT"[..], &[version, 2, 0, 0]].concat();
        let connect = [head, no_properties(version), text(id)].concat();
        client.send(0x10, &connect);
        assert_eq!(client.expect(0x20)[..2], [0, 0]);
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
        self.subscribe_at(topic, 1);
    }

    fn subscribe_at(&mut self, topic: &str, qos: u8) {
        self.send(0x82, &[b"\0\x01".to_vec(), text(topic), vec![qos]].concat());
        assert_eq!(self.expect(0x90), [0, 1, qos]);
    }

    fn publish(&mut self, id: u16, topic: &str, payload: &[u8]) {
        let body = [&text(topic)[..], &id.to_be_bytes(), payload].concat();
        self.send(0x32, &body);
        assert_eq!(self.expect(0x40), id.to_be_bytes());
    }

    fn publish_qos0(&mut self, topic: &str, payload: &[u8]) {
        self.send(0x30, &[&text(topic)[..], payload].concat());
    }

    /// The topic and the payload of the next message, sent at QoS 0.
    fn next_qos0(&mut self) -> std::io::Result<(String, Vec<u8>)> {
        let (first, mut body) = self.read()?;
        assert_eq!(first & 0xf6, 0x30);
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let payload = body.split_off(topic);
        Ok((String::from_utf8(body.split_off(2)).unwrap(), payload))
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
/// than the room: one that reads waits until they are closed, a roomful at a
/// time, and not for each message.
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
        let patient = Some(Duration::from_secs(15));
        reader.0.set_read_timeout(patient).unwrap();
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
        let sent = Instant::now();
        for id in 9..=60 {
            publisher.publish(id, "fast", &id.to_be_bytes());
            assert_eq!(reader.next_message("fast"), id.to_be_bytes());
        }
        // Seven of them fill the room, or three that of a shard, which has
        // twelve: four rounds of 2.2 s, and the rest is for the store to read
        // 24 MiB beside the other tests. Closed one at a time, ten of those
        // twelve would take 22 s, and the write limit alone 60 s.
        let took = sent.elapsed();
        assert!(took < Duration::from_secs(20), "{run:?}: {took:?}");
        assert!(broker.closes_for_room(1) > 0, "{run:?}");
        assert_eq!(broker.closed("write_timeout"), 0, "{run:?}");
    }
}

/// Clients hold more than the room: two take nothing and the others a byte per
/// second. One that reads 1 Mbit/s without a stop holds some too, and is not
/// closed when they are: it gets all its messages.
#[test]
fn a_client_that_reads_slowly_is_not_closed_for_those_that_do_not() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut steady = Client::narrow(&broker, "steady");
        steady.subscribe("steady");
        let mut slow: Vec<_> = (0..12)
            .map(|index| Client::narrow(&broker, &format!("slow-{index}")))
            .collect();
        for client in &mut slow {
            client.subscribe("slow");
            let brief = Some(Duration::from_millis(1));
            client.0.set_read_timeout(brief).unwrap();
        }
        let silent = 2;
        std::thread::spawn(move || {
            loop {
                for client in &mut slow[silent..] {
                    let _ = client.0.read(&mut [0]);
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
        let mut publisher = Client::connect(&broker, "publisher");
        // It takes 10 s to read them, more than it waits behind the others. It
        // acknowledges none: these are all that the broker sends it so.
        const COUNT: u16 = 20;
        let patient = Some(Duration::from_secs(30));
        steady.0.set_read_timeout(patient).unwrap();
        for id in 1..=COUNT {
            publisher.publish(id, "steady", &numbered(id.into(), 64 << 10));
        }
        let reading = std::thread::spawn(move || {
            let mut left = usize::from(COUNT) * ((64 << 10) + 2 + "steady".len() + 2 + 4);
            while left > 0 {
                let mut part = vec![0; left.min(16 << 10)];
                steady.0.read_exact(&mut part).expect("it is not closed");
                left -= part.len();
                std::thread::sleep(Duration::from_millis(125));
            }
        });
        let long = vec![b's'; LONG];
        for id in COUNT + 1..=COUNT + 8 {
            publisher.publish(id, "slow", &long);
        }
        reading.join().unwrap();
        assert!(broker.closes_for_room(silent + 1) > silent, "{run:?}");
        assert_eq!(broker.closed("write_timeout"), 0, "{run:?}");
    }
}

/// One client that takes nothing holds all the room, and the message of
/// another waits for it. Nothing else happens in the broker, which must wake
/// by itself.
#[test]
fn a_broker_with_nothing_else_to_do_gives_the_room_back() {
    for run in RUNS {
        // 1 MiB for the messages loaded from the store.
        let broker = Broker::start_with(run, if run.1 == "0" { "3M" } else { "6M" }, 5);
        let mut silent = Client::narrow(&broker, "silent");
        silent.subscribe("slow");
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("fast");
        let mut publisher = Client::connect(&broker, "publisher");
        for id in 1..=4 {
            publisher.publish(id, "slow", &vec![b's'; LONG]);
        }
        publisher.publish(5, "fast", b"at last");
        assert_eq!(reader.next_message("fast"), b"at last", "{run:?}");
        // With shards, the two may not share the same room.
        if run.1 == "0" {
            assert_eq!(broker.closes_for_room(1), 1, "{run:?}");
        }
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

/// `length` bytes that begin with `number`.
fn numbered(number: u32, length: usize) -> Vec<u8> {
    let mut payload = vec![b'q'; length];
    payload[..4].copy_from_slice(&number.to_be_bytes());
    payload
}

fn number_of(payload: &[u8]) -> u32 {
    u32::from_be_bytes(payload[..4].try_into().unwrap())
}

/// The exchanges that the broker keeps for a connection.
const WINDOW: u16 = 20;

/// A client receives a message of 1 MiB at 2 Mbit/s and sends messages
/// meanwhile, one more than the exchanges the broker keeps for a connection.
/// MQTT 3.1.1 announces it no such number: the last waits until the answers of
/// the others have left, behind the long message, and nobody is closed.
#[test]
fn a_message_over_the_window_waits_for_the_answers_behind_a_long_one() {
    for run in RUNS {
        a_window_and_one_behind_a_long_one(run, false);
    }
}

/// The same, and the client ends its side after the last. It goes on reading,
/// so the last is taken, though that lasts longer than the limit of an end
/// that waits, one second here.
#[test]
fn a_message_over_the_window_is_taken_when_its_client_ends_and_goes_on_reading() {
    for run in RUNS {
        a_window_and_one_behind_a_long_one(run, true);
    }
}

fn a_window_and_one_behind_a_long_one(run: (&str, &str), ends: bool) {
    let broker = Broker::start_with(run, "24M", if ends { 1 } else { 5 });
    let mut slow = Client::narrow(&broker, "slow");
    slow.subscribe("long");
    let mut reader = Client::connect(&broker, "reader");
    reader.subscribe_at("in", 0);
    let mut publisher = Client::connect(&broker, "publisher");
    publisher.publish(1, "long", &vec![b's'; LONG]);
    // The long message is on its way.
    let mut left = 1 + 3 + 2 + "long".len() + 2 + LONG;
    let mut part = vec![0; 16 << 10];
    slow.0.read_exact(&mut part[..1]).unwrap();
    left -= 1;
    for id in 1..=WINDOW + 1 {
        if id > WINDOW {
            // The answers of the others are ready, and cannot leave.
            std::thread::sleep(Duration::from_millis(500));
        }
        slow.send(0x32, &[&text("in")[..], &id.to_be_bytes(), b"m"].concat());
    }
    if ends {
        slow.0.shutdown(Shutdown::Write).unwrap();
    }
    while left > 0 {
        let length = left.min(part.len());
        slow.0
            .read_exact(&mut part[..length])
            .unwrap_or_else(|error| panic!("{run:?}: {left} bytes left: {error}"));
        left -= length;
        std::thread::sleep(Duration::from_millis(62));
    }
    // The last answer may not be written to a client that has ended its side.
    for id in 1..=if ends { WINDOW } else { WINDOW + 1 } {
        assert_eq!(slow.expect(0x40), id.to_be_bytes(), "{run:?}");
    }
    for _ in 0..=WINDOW {
        assert!(reader.expect(0x30).ends_with(b"m"), "{run:?}");
    }
}

/// The former connection of a device takes nothing any longer, as when its
/// link is cut. In MQTT 5 it is owed a DISCONNECT, and two seconds for it. The
/// device that comes back has its CONNACK at once: they have passed.
#[test]
fn a_device_that_comes_back_does_not_wait_for_its_blocked_connection() {
    for run in QOS0_RUNS {
        let broker = Broker::start(run);
        // With this buffer and the segments of loopback, the system takes a
        // last few bytes once it has said that it takes no more.
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(4 << 10).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        let mut former = Client::opened_as(5, socket.into(), "device");
        let filter = [b"\0\x01\0".to_vec(), text("long"), vec![0]].concat();
        former.send(0x82, &filter);
        former.expect(0x90);
        let mut source = Client::connect(&broker, "source");
        for _ in 0..4 {
            source.publish_qos0("long", &vec![b's'; LONG]);
        }
        former.0.read_exact(&mut [0]).unwrap();
        // The attempt a second after the output stopped, then the two.
        std::thread::sleep(Duration::from_millis(3_500));
        let asked = Instant::now();
        Client::connect(&broker, "device");
        let waited = asked.elapsed();
        assert!(waited < Duration::from_secs(1), "{run:?}: {waited:?}");
    }
}

/// Clients publish at QoS 1 and read nothing: each has the answers of eight
/// messages of 1 MiB behind a long one. Those messages are in the store, and
/// are together the most that the messages being accepted ever take. The
/// publications of another client are answered all the same. (A debug build
/// needs half a minute to write as much in the log: it is not played here.)
#[test]
fn publishers_that_read_nothing_do_not_hold_back_the_others() {
    for run in [("durable", "0"), ("durable", "2"), ("volatile", "0")] {
        let broker = Broker::start_with(run, "96M", 5);
        let mut silent: Vec<_> = (0..6)
            .map(|index| Client::narrow(&broker, &format!("silent-{index}")))
            .collect();
        for client in &mut silent {
            client.subscribe_at("long", 0);
        }
        let mut witness = Client::connect(&broker, "witness");
        witness.subscribe("in");
        let long = vec![b's'; LONG];
        let mut source = Client::connect(&broker, "source");
        source.publish_qos0("long", &long);
        for client in &mut silent {
            client.0.read_exact(&mut [0]).unwrap();
        }
        for id in 1u16..=8 {
            for client in &mut silent {
                let body = [&text("in")[..], &id.to_be_bytes(), &long].concat();
                client.send(0x32, &body);
            }
        }
        for _ in 0..8 * silent.len() {
            assert!(witness.next_message("in") == long, "{run:?}");
        }
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("fast");
        for version in [4, 5] {
            let stream = TcpStream::connect(broker.addr).unwrap();
            let mut publisher = Client::opened_as(version, stream, "publisher");
            for qos in [1, 2] {
                let id = vec![0, qos];
                let none = no_properties(version);
                let body = [text("fast"), id.clone(), none, vec![version]].concat();
                publisher.send(0x30 | qos << 1, &body);
                let answer = publisher
                    .read()
                    .unwrap_or_else(|error| panic!("{run:?}, MQTT {version}, QoS {qos}: {error}"));
                assert_eq!(answer, (0x30 + 0x10 * qos, id.clone()), "{run:?}");
                if qos == 2 {
                    publisher.send(0x62, &id);
                    assert_eq!(publisher.expect(0x70), id, "{run:?}");
                }
                assert_eq!(reader.next_message("fast"), [version], "{run:?}");
            }
        }
        assert_eq!(broker.closed("input_capacity"), 0, "{run:?}");
    }
}

/// One client takes nothing of the messages at QoS 0 that a hundred others
/// read: these get each of them. The first loses the oldest that waited for
/// it, is not closed, and has the last ones when it reads again.
#[test]
fn a_client_that_takes_nothing_costs_nothing_to_a_hundred_that_read() {
    const ROUNDS: u32 = 48;
    const ROUND: u32 = 4;
    for run in QOS0_RUNS {
        let broker = Broker::start(run);
        let mut slow = Client::narrow(&broker, "slow");
        slow.subscribe_at("all", 0);
        let mut readers: Vec<_> = (0..100)
            .map(|index| Client::connect(&broker, &format!("reader-{index}")))
            .collect();
        for reader in &mut readers {
            reader.subscribe_at("all", 0);
        }
        let mut publisher = Client::connect(&broker, "publisher");
        for round in 0..ROUNDS {
            let numbers = round * ROUND..(round + 1) * ROUND;
            for number in numbers.clone() {
                publisher.publish_qos0("all", &numbered(number, 64 << 10));
            }
            for reader in &mut readers {
                for number in numbers.clone() {
                    let (_, payload) = reader.next_qos0().unwrap();
                    assert_eq!(number_of(&payload), number, "{run:?}");
                }
            }
        }
        let mut got = vec![number_of(&slow.next_qos0().unwrap().1)];
        while got.last() != Some(&(ROUNDS * ROUND - 1)) {
            got.push(number_of(&slow.next_qos0().unwrap().1));
        }
        assert_eq!(got[0], 0);
        assert!(got.len() < (ROUNDS * ROUND) as usize, "{run:?}");
        assert!(got.is_sorted_by(|one, next| one < next), "{run:?}: {got:?}");
        assert_eq!(broker.closed("write_room_needed"), 0, "{run:?}");
    }
}

/// Clients that take a byte per second have being written at QoS 0 all that
/// the room takes of messages of 1 MiB: some are closed, and those of one that
/// reads, as long, have it again.
#[test]
fn what_is_written_to_clients_that_take_nothing_gives_the_room_of_qos0_back() {
    for run in QOS0_RUNS {
        let broker = Broker::start(run);
        let mut slow: Vec<_> = (0..24)
            .map(|index| {
                let mut client = Client::narrow(&broker, &format!("slow-{index}"));
                client.subscribe_at(&format!("slow/{index}"), 0);
                let brief = Some(Duration::from_millis(1));
                client.0.set_read_timeout(brief).unwrap();
                client
            })
            .collect();
        let count = slow.len();
        std::thread::spawn(move || {
            loop {
                for client in &mut slow {
                    let _ = client.0.read(&mut [0]);
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe_at("fast", 0);
        let mut publisher = Client::connect(&broker, "publisher");
        // The system takes the first ones for each.
        for _ in 0..12 {
            for index in 0..count {
                publisher.publish_qos0(&format!("slow/{index}"), &numbered(0, LONG));
            }
        }
        publisher.publish(1, "nobody", b"");
        let (tell, read) = std::sync::mpsc::channel();
        reader.0.set_read_timeout(None).unwrap();
        std::thread::spawn(move || {
            while let Ok((_, payload)) = reader.next_qos0() {
                let _ = tell.send(number_of(&payload));
            }
        });
        let begun = Instant::now();
        let mut number = 0;
        loop {
            publisher.publish_qos0("fast", &numbered(number, LONG));
            if read.recv_timeout(Duration::from_millis(100)).is_ok() {
                break;
            }
            number += 1;
            // The write limit alone would take 60 s.
            assert!(begun.elapsed() < Duration::from_secs(20), "{run:?}");
        }
        for next in number + 1..number + 20 {
            publisher.publish_qos0("fast", &numbered(next, LONG));
            while read.recv_timeout(Duration::from_secs(10)).unwrap() != next {}
        }
        assert!(broker.closes_for_room(1) > 0, "{run:?}");
        assert_eq!(broker.closed("write_timeout"), 0, "{run:?}");
    }
}

/// The retained messages that a new subscription is owed are sent, however
/// slowly it reads, and whatever the live messages at QoS 0 that wait behind
/// them lose for want of room.
#[test]
fn a_slow_client_gets_each_retained_message_of_its_subscription() {
    const KEPT: u32 = 12;
    for run in RUNS {
        let broker = Broker::start(run);
        let mut publisher = Client::connect(&broker, "publisher");
        for number in 0..KEPT {
            let topic = text(&format!("kept/{number:02}"));
            let body = [&topic[..], &[0, 1], &numbered(number, LONG)].concat();
            publisher.send(0x33, &body);
            assert_eq!(publisher.expect(0x40), [0, 1]);
        }
        let mut slow = Client::narrow(&broker, "slow");
        slow.subscribe_at("kept/#", 0);
        for number in 0..2 * KEPT {
            publisher.publish_qos0("kept/live", &numbered(number, LONG));
        }
        publisher.publish(2, "nobody", b"");
        let (mut kept, mut live) = (Vec::new(), Vec::new());
        while kept.len() < KEPT as usize || live.last() != Some(&(2 * KEPT - 1)) {
            let (topic, payload) = slow.next_qos0().unwrap();
            let list = if topic == "kept/live" {
                &mut live
            } else {
                &mut kept
            };
            list.push(number_of(&payload));
        }
        kept.sort_unstable();
        assert_eq!(kept, (0..KEPT).collect::<Vec<_>>(), "{run:?}");
        assert!(
            live.is_sorted_by(|one, next| one < next),
            "{run:?}: {live:?}"
        );
        assert_eq!(broker.closed("write_room_needed"), 0, "{run:?}");
    }
}
