//! The order in which a client gets what another one publishes on one topic, at
//! QoS 0 and above, over loopback TCP against the real executable, with a
//! minimal MQTT 3.1.1 client written here.
#![cfg(target_os = "linux")]

use socket2::{Domain, Socket, Type};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The store and the delivery shards of each run.
const RUNS: [(&str, &str); 4] = [
    ("durable", "0"),
    ("log", "0"),
    ("durable", "2"),
    ("log", "2"),
];

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start((storage, shards): (&str, &str)) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-qos0-order-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(more) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(more.split_whitespace());
        }
        let mut child = command
            .arg("--db")
            .arg(dir.join("store.sqlite"))
            .args(["--storage-mode", storage, "--delivery-shards", shards])
            .args(["--listen", "127.0.0.1:0"])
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

/// A PUBLISH at `qos`, with the identifier `id` above QoS 0.
fn publish(qos: u8, id: u16, topic: &str, payload: &str) -> Vec<u8> {
    let mut body = text(topic);
    if qos > 0 {
        body.extend(id.to_be_bytes());
    }
    body.extend(payload.as_bytes());
    packet(0x30 | qos << 1, &body)
}

struct Client(TcpStream);

impl Client {
    /// One with Clean Session 1.
    fn connect(broker: &Broker, id: &str) -> Self {
        Self::opened(TcpStream::connect(broker.addr).unwrap(), id, None)
    }

    /// The same, with a Will: its QoS, its topic and its payload.
    fn with_will(broker: &Broker, id: &str, will: (u8, &str, &str)) -> Self {
        Self::opened(TcpStream::connect(broker.addr).unwrap(), id, Some(will))
    }

    fn opened(stream: TcpStream, id: &str, will: Option<(u8, &str, &str)>) -> Self {
        stream.set_nodelay(true).unwrap();
        let patient = Some(Duration::from_secs(20));
        stream.set_read_timeout(patient).unwrap();
        let mut client = Self(stream);
        let flags = 0x02 | will.map_or(0, |(qos, ..)| 0x04 | qos << 3);
        let mut connect = [b"\0\x04MQTT\x04".as_slice(), &[flags, 0, 0], &text(id)].concat();
        if let Some((_, topic, payload)) = will {
            connect.extend([text(topic), text(payload)].concat());
        }
        client.write(&packet(0x10, &connect));
        client.expect(0x20, &[0, 0]);
        client
    }

    /// One with Clean Session 0, whose session was there or not.
    fn resume(broker: &Broker, id: &str) -> Self {
        let stream = TcpStream::connect(broker.addr).unwrap();
        stream.set_nodelay(true).unwrap();
        let patient = Some(Duration::from_secs(20));
        stream.set_read_timeout(patient).unwrap();
        let mut client = Self(stream);
        let connect = [b"\0\x04MQTT\x04\0\0\0".to_vec(), text(id)].concat();
        client.write(&packet(0x10, &connect));
        let (first, body) = client.read();
        assert_eq!((first, body[1]), (0x20, 0));
        client
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).unwrap();
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut byte = [0];
        self.0.read_exact(&mut byte).unwrap();
        let first = byte[0];
        let (mut length, mut shift) = (0, 0);
        loop {
            self.0.read_exact(&mut byte).unwrap();
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0; length];
        self.0.read_exact(&mut body).unwrap();
        (first, body)
    }

    fn expect(&mut self, first: u8, body: &[u8]) {
        assert_eq!(self.read(), (first, body.to_vec()));
    }

    /// A subscription of `topic`, granted QoS 0.
    fn subscribe(&mut self, topic: &str) {
        self.subscribe_at(topic, 0);
    }

    fn subscribe_at(&mut self, topic: &str, qos: u8) {
        let body = [b"\0\x01".to_vec(), text(topic), vec![qos]].concat();
        self.write(&packet(0x82, &body));
        self.expect(0x90, &[0, 1, qos]);
    }

    /// The payload of the next message, acknowledged if it is at QoS 1.
    fn take(&mut self) -> String {
        let (first, body) = self.read();
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let payload = topic + usize::from(first & 0x06);
        self.write(&match first & 0x0e {
            0 => Vec::new(),
            2 => packet(0x40, &body[topic..payload]),
            _ => panic!("{first:#x}"),
        });
        String::from_utf8(body[payload..].to_vec()).unwrap()
    }

    /// The exchange of the message `id`, published at `qos`, ends.
    fn finish(&mut self, qos: u8, id: u16) {
        let id = id.to_be_bytes();
        if qos == 1 {
            return self.expect(0x40, &id);
        }
        self.expect(0x50, &id);
        self.write(&packet(0x62, &id));
        self.expect(0x70, &id);
    }

    /// The number that is the payload of the next message, added to `got`.
    fn push_next(&mut self, got: &mut Vec<u32>) -> u32 {
        let number = self.next().parse().unwrap();
        got.push(number);
        number
    }

    /// The payload of the next message, sent at QoS 0.
    fn next(&mut self) -> String {
        let (first, body) = self.read();
        assert_eq!(first, 0x30);
        let topic = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        String::from_utf8(body[topic..].to_vec()).unwrap()
    }
}

/// One at QoS 0 comes after the one at QoS 1 or 2 that its client published
/// before it.
#[test]
fn a_message_at_qos0_comes_after_the_one_before_it() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("t");
        let mut publisher = Client::connect(&broker, "publisher");
        for qos in [1, 2] {
            for id in 1..=100 {
                let (first, second) = (format!("a{id}"), format!("b{id}"));
                let both = [publish(qos, id, "t", &first), publish(0, 0, "t", &second)];
                publisher.write(&both.concat());
                publisher.finish(qos, id);
                let got = [reader.next(), reader.next()];
                assert_eq!(got, [first, second], "{run:?}, QoS {qos}");
            }
        }
    }
}

/// The same for readers at QoS 1, which have one of them from the store and the
/// other from memory: each ends on the last one, with RETAIN or not. A device
/// goes on, off, and on again.
#[test]
fn a_reader_at_qos1_ends_on_the_last_message() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut readers: Vec<_> = (0..12)
            .map(|index| Client::connect(&broker, &format!("reader{index}")))
            .collect();
        for reader in &mut readers {
            reader.subscribe_at("t", 1);
        }
        // The broker has read what it stored for them before they came.
        std::thread::sleep(Duration::from_millis(200));
        let mut publisher = Client::connect(&broker, "publisher");
        for retain in [0, 1] {
            for turn in 0..50 {
                let (first, last) = (2 * turn + 1, 2 * turn + 2);
                let sent = [(1, first, "on"), (0, 0, "off"), (1, last, "again")];
                let mut burst = Vec::new();
                for (qos, id, value) in sent {
                    let mut one = publish(qos, id, "t", value);
                    one[0] |= retain;
                    burst.extend(one);
                }
                publisher.write(&burst);
                publisher.finish(1, first);
                publisher.finish(1, last);
                for reader in &mut readers {
                    let got = [reader.take(), reader.take(), reader.take()];
                    assert_eq!(got, ["on", "off", "again"], "{run:?}, RETAIN {retain}");
                }
            }
        }
    }
}

/// A publisher that leaves at once has published all that it sent, in order.
#[test]
fn a_disconnected_publisher_leaves_its_messages_in_order() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("t");
        for id in 1..=20 {
            let mut publisher = Client::connect(&broker, "publisher");
            let (first, second) = (format!("a{id}"), format!("b{id}"));
            let all = [
                publish(1, id, "t", &first),
                publish(0, 0, "t", &second),
                packet(0xe0, &[]),
            ];
            publisher.write(&all.concat());
            assert_eq!([reader.next(), reader.next()], [first, second], "{run:?}");
        }
    }
}

/// The order is that of the client, not of its connection: what it publishes on
/// the next one, in a new session, comes after what was accepted before.
#[test]
fn a_message_comes_after_those_of_the_connection_before() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("t");
        for id in 1..=20 {
            let (first, second) = (format!("a{id}"), format!("b{id}"));
            let mut before = Client::connect(&broker, "publisher");
            before.write(&publish(1, id, "t", &first));
            before.finish(1, id);
            let mut after = Client::connect(&broker, "publisher");
            after.write(&publish(0, 0, "t", &second));
            assert_eq!([reader.next(), reader.next()], [first, second], "{run:?}");
        }
    }
}

/// A Will is the last message of a connection, whatever its QoS: it comes after
/// those before it, and before what its client publishes once it is back. That
/// client left without a DISCONNECT, or the new connection took its place.
#[test]
fn a_will_comes_between_the_messages_of_two_connections() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("t");
        for qos in 0..=2 {
            for id in 1..=20 {
                let all = ["a", "will", "b"].map(|name| format!("{name}{id}"));
                let will = (qos, "t", &all[1][..]);
                let mut before = Client::with_will(&broker, "publisher", will);
                before.write(&publish(1, id, "t", &all[0]));
                before.finish(1, id);
                let before = (id % 2 == 0).then_some(before);
                let mut after = Client::connect(&broker, "publisher");
                after.write(&publish(0, 0, "t", &all[2]));
                let got = [reader.next(), reader.next(), reader.next()];
                assert_eq!(got, all, "{run:?}, QoS {qos}");
                after.write(&packet(0xe0, &[]));
                drop(before);
            }
        }
    }
}

/// A reader leaves and comes back all the time while a client publishes the odd
/// numbers at QoS 1 and the even ones at QoS 0. What it gets on all of its
/// connections is in order: the messages stored in its absence come before those
/// received since it is back.
#[test]
fn a_reader_that_comes_back_gets_all_in_order() {
    const ROUNDS: usize = 30;
    for run in RUNS {
        let broker = Broker::start(run);
        Client::resume(&broker, "reader").subscribe("t");
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let publisher = scope.spawn(|| {
                let mut publisher = Client::connect(&broker, "publisher");
                let mut last = 0;
                for id in 1..=20_000 {
                    let stops = stop.load(Ordering::Relaxed);
                    let (first, second) = (last + 1, last + 2);
                    let both = [
                        publish(1, id, "t", &first.to_string()),
                        publish(0, 0, "t", &second.to_string()),
                    ];
                    publisher.write(&both.concat());
                    publisher.finish(1, id);
                    last = second;
                    if stops {
                        break;
                    }
                }
                last
            });
            let mut got: Vec<u32> = Vec::new();
            for round in 0..ROUNDS {
                let mut reader = Client::resume(&broker, "reader");
                // One at QoS 0: it has caught up with what is live.
                while !reader.push_next(&mut got).is_multiple_of(2) {}
                if round % 2 == 0 {
                    reader.write(&packet(0xe0, &[]));
                }
            }
            let mut reader = Client::resume(&broker, "reader");
            stop.store(true, Ordering::Relaxed);
            let last = publisher.join().unwrap();
            while reader.push_next(&mut got) != last {}
            assert!(got.is_sorted_by(|a, b| a < b), "{run:?}: {got:?}");
        });
    }
}

/// The order is kept for each topic of a client. `c`, on another topic, may
/// come before `b`, or even before `a`: only `b` waits for the commit of `a`.
/// This is the rule, not a defect.
#[test]
fn a_message_on_another_topic_does_not_wait() {
    for run in RUNS {
        let broker = Broker::start(run);
        let mut reader = Client::connect(&broker, "reader");
        reader.subscribe("t/1");
        reader.subscribe("t/2");
        let mut publisher = Client::connect(&broker, "publisher");
        for id in 1..=100 {
            let all = [
                publish(1, id, "t/1", "a"),
                publish(0, 0, "t/1", "b"),
                publish(0, 0, "t/2", "c"),
            ];
            publisher.write(&all.concat());
            publisher.finish(1, id);
            let got = [reader.next(), reader.next(), reader.next()];
            let mut on_the_first = got.to_vec();
            on_the_first.retain(|payload| payload != "c");
            assert_eq!(on_the_first, ["a", "b"], "{run:?}");
            assert!(got.contains(&"c".to_owned()), "{run:?}");
        }
    }
}

/// A client that does not read is served from memory, whatever the QoS of the
/// publications: it misses the oldest ones, and ends on the last.
#[test]
fn a_client_that_was_too_slow_ends_on_the_last_message() {
    // More than wait in a queue and in the buffers of the connection.
    const COUNT: u16 = 2_000;
    const WINDOW: u16 = 10;
    for run in RUNS {
        let broker = Broker::start(run);
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(16 << 10).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        let mut slow = Client::opened(socket.into(), "slow", None);
        slow.subscribe("t");
        let mut publisher = Client::connect(&broker, "publisher");
        for id in 1..=COUNT {
            publisher.write(&publish(1, id, "t", &format!("{id:020000}")));
            if id > WINDOW {
                publisher.finish(1, id - WINDOW);
            }
        }
        for id in COUNT - WINDOW + 1..=COUNT {
            publisher.finish(1, id);
        }
        let mut got = vec![slow.next().parse::<u16>().unwrap()];
        while *got.last().unwrap() != COUNT {
            got.push(slow.next().parse().unwrap());
        }
        assert!(got.is_sorted_by(|a, b| a < b), "{run:?}");
        assert!(got.len() < usize::from(COUNT), "{run:?}: {}", got.len());
    }
}
