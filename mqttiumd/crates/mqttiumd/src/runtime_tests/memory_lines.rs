//! The messages at QoS 1 and 2 of sessions that end with their connection, kept
//! in memory (`Owner::set_memory_lines`), from a client to the others.
use super::*;
use crate::auth::acl::{AclPolicy, AclRules};
use crate::net::reactor::{InlinePool, Reactors};
use std::io::ErrorKind;

/// What a client is sent before it acknowledges some.
const WINDOW: u16 = 8;
/// The room of the messages, but where a test wants less.
const ROOM: u64 = 1 << 20;
const TOPIC: u8 = b'a';

trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

/// How the broker serves the connections of a test.
enum Served {
    /// The I/O threads that the process shares.
    Threads,
    /// The thread of the coordinator, which is that of the test.
    Owner(InlinePool),
    Tls,
}

struct Client {
    generation: ConnectionGeneration,
    stream: Box<dyn Stream>,
    /// What it has read and is not a whole packet yet.
    read: Vec<u8>,
    /// The packets that it has read and not looked at yet.
    packets: VecDeque<(u8, Vec<u8>)>,
    published: u16,
}

struct Bench<'a, 'b> {
    runtime: &'a mut Runtime<'b>,
    directory: &'a Path,
    served: Served,
}

fn with_bench(served: Served, room: u64, test: impl FnOnce(&mut Bench<'_, '_>)) {
    with_runtime(1024, |runtime, directory| {
        runtime.owner.set_memory_lines(room);
        test(&mut Bench {
            runtime,
            directory,
            served,
        });
    });
}

impl Bench<'_, '_> {
    fn turn(&mut self) {
        pump(self.runtime);
        if let Served::Owner(pool) = &self.served {
            pool.pass(Duration::ZERO);
        }
    }

    fn until(&mut self, condition: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !condition(self) {
            assert!(Instant::now() < deadline, "{}", self.runtime.rest_report());
            self.turn();
        }
    }

    /// A new client of a session that ends as `expiry` says.
    fn client(&mut self, name: &[u8], expiry: SessionExpiry) -> Client {
        let runtime = &mut *self.runtime;
        let (generation, stream, socket): (_, Box<dyn Stream>, _) = match &self.served {
            Served::Threads => {
                let (generation, stream) = peer(runtime);
                let socket = stream.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
            Served::Owner(pool) => {
                let (generation, _) = peer(runtime);
                let (stream, server) = test_connection();
                let io = net::spawn_with_ready_on(
                    &pool.0,
                    server,
                    runtime.clock.clone(),
                    runtime.wake.clone(),
                    (runtime.ready_peers.clone(), generation.get()),
                    runtime.system_clock,
                )
                .unwrap();
                let peer = runtime.peers.get_mut(&generation).unwrap();
                let before = std::mem::replace(&mut peer.io, io);
                before.close();
                runtime.retiring.push(before);
                let socket = stream.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
            Served::Tls => {
                let (generation, stream) = tls_test_peer(runtime, self.directory);
                let socket = stream.sock.try_clone().unwrap();
                (generation, Box::new(stream), socket)
            }
        };
        let connect = codec::Connect {
            clean_start: true,
            expiry,
            receive_maximum: WINDOW,
            ..connect_packet(name)
        };
        runtime.connect(generation, connect).unwrap();
        (socket.set_read_timeout(Some(Duration::from_millis(1)))).unwrap();
        let mut client = Client {
            generation,
            stream,
            read: Vec::new(),
            packets: VecDeque::new(),
            published: 0,
        };
        client.reads(self, 0x20);
        client
    }

    /// The same, subscribed to `TOPIC` at `qos`.
    fn reader(&mut self, name: &[u8], expiry: SessionExpiry, qos: u8) -> Client {
        let mut client = self.client(name, expiry);
        client.sends(&[0x82, 7, 0, 1, 0, 0, 1, TOPIC, qos]);
        client.reads(self, 0x90);
        client
    }

    /// The details of the records of `kind`.
    fn records(&self, kind: &str) -> Vec<serde_json::Value> {
        let records = journal_records(self.directory).into_iter();
        records
            .filter(|record| record["kind"] == kind)
            .map(|record| record["details"].clone())
            .collect()
    }
}

impl Client {
    fn sends(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
        self.stream.flush().unwrap();
    }

    /// The next packet of `kind`.
    fn reads(&mut self, bench: &mut Bench<'_, '_>, kind: u8) -> Vec<u8> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(at) = self.packets.iter().position(|one| one.0 == kind) {
                return self.packets.remove(at).unwrap().1;
            }
            assert!(
                Instant::now() < deadline,
                "no packet {kind:x}; {}",
                bench.runtime.rest_report()
            );
            bench.turn();
            self.takes_what_is_there();
        }
    }

    fn takes_what_is_there(&mut self) {
        let mut some = [0; 4096];
        match self.stream.read(&mut some) {
            Ok(0) => panic!("the broker closed the connection"),
            Ok(count) => self.read.extend(&some[..count]),
            Err(error) => assert!(matches!(
                error.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut
            )),
        }
        while let [first, length, rest @ ..] = &self.read[..]
            && let Some(body) = rest.get(..usize::from(*length))
        {
            assert!(*length < 0x80, "a short packet");
            let packet = (*first, body.to_vec());
            self.read.drain(..2 + packet.1.len());
            self.packets.push_back(packet);
        }
    }

    /// Publishes its next message, whose payload begins with its number, and
    /// goes on once it is acknowledged.
    fn publishes(&mut self, bench: &mut Bench<'_, '_>, qos: u8, length: usize) {
        self.published += 1;
        let id = self.published.to_be_bytes();
        let mut payload = vec![0; length];
        payload[..2].copy_from_slice(&id);
        let head = [
            0x30 | qos << 1,
            6 + length as u8,
            0,
            1,
            TOPIC,
            id[0],
            id[1],
            0,
        ];
        self.sends(&[&head[..], &payload].concat());
        if qos == 1 {
            assert_eq!(self.reads(bench, 0x40)[..2], id);
        } else {
            assert_eq!(self.reads(bench, 0x50)[..2], id);
            self.sends(&[0x62, 2, id[0], id[1]]);
            assert_eq!(self.reads(bench, 0x70)[..2], id);
        }
    }

    /// Reads the next message, sent at `qos`, and ends its exchange. Returns its
    /// number.
    fn takes(&mut self, bench: &mut Bench<'_, '_>, qos: u8) -> u16 {
        let body = self.reads(bench, 0x30 | qos << 1);
        let id = [body[3], body[4]];
        if qos == 1 {
            self.sends(&[0x40, 2, id[0], id[1]]);
        } else {
            self.sends(&[0x50, 2, id[0], id[1]]);
            assert_eq!(self.reads(bench, 0x62)[..2], id);
            self.sends(&[0x70, 2, id[0], id[1]]);
        }
        u16::from_be_bytes([body[6], body[7]])
    }
}

const ENDS: SessionExpiry = SessionExpiry::OnDisconnect;

/// More messages than the readers have a window for, and than their connections
/// are given ahead: each reader has a window full of them, then all, in their
/// order. One whose session lasts has them from the store meanwhile.
fn messages_reach_their_readers(served: Served, lasting: bool) {
    const COUNT: u16 = 130;
    with_bench(served, ROOM, |bench| {
        let mut readers = vec![
            (bench.reader(b"once", ENDS, 1), 1),
            (bench.reader(b"twice", ENDS, 2), 2),
        ];
        if lasting {
            readers.push((bench.reader(b"lasting", SessionExpiry::Never, 1), 1));
        }
        for (at, (reader, _)) in readers.iter().enumerate() {
            let runs = bench.runtime.owner.runs_exchanges(reader.generation);
            assert_eq!(runs, (at < 2).then_some(WINDOW));
        }
        let mut publisher = bench.client(b"publisher", ENDS);
        for _ in 0..COUNT {
            publisher.publishes(bench, 2, 2);
        }
        for (reader, qos) in &mut readers {
            for number in 1..=COUNT {
                assert_eq!(reader.takes(bench, *qos), number);
            }
        }
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == 0);
        let written = |bench: &Bench<'_, '_>| {
            let mut written = bench.records("frame_written");
            written.retain(|record| record["packet_kind"] == "PUBLISH");
            written
        };
        let all = readers.len() * usize::from(COUNT);
        bench.until(|bench| written(bench).len() == all);
        assert!((written(bench).iter()).all(|record| record["qos"].is_null()));
        assert!(bench.records("qos0_dropped").is_empty());
        assert!(bench.records("session_queue_dropped").is_empty());
    });
}

#[test]
fn messages_in_memory_reach_their_readers_through_the_io_threads() {
    messages_reach_their_readers(Served::Threads, false);
}

#[test]
fn messages_in_memory_reach_their_readers_from_the_coordinator() {
    messages_reach_their_readers(Served::Owner(Reactors::inline_for_test()), false);
}

#[test]
fn messages_in_memory_reach_their_readers_under_tls() {
    messages_reach_their_readers(Served::Tls, false);
}

#[test]
fn messages_in_memory_reach_their_readers_beside_a_session_that_lasts() {
    messages_reach_their_readers(Served::Threads, true);
}

/// The copies that a SUBSCRIBE makes come from the store, at the QoS of their
/// message, before what is published after it.
#[test]
fn the_copies_of_retained_messages_come_before_what_follows() {
    with_bench(Served::Threads, ROOM, |bench| {
        let mut publisher = bench.client(b"publisher", ENDS);
        let mut reader = bench.client(b"reader", ENDS);
        for (qos, name) in [(1, b'b'), (0, b'c'), (2, b'd')] {
            let id: &[u8] = if qos == 0 { &[] } else { &[0, 9] };
            let head = [0x31 | qos << 1, 5 + id.len() as u8, 0, 1, name];
            publisher.sends(&[&head[..], id, &[0, name]].concat());
            if qos == 1 {
                publisher.reads(bench, 0x40);
            } else if qos == 2 {
                publisher.reads(bench, 0x50);
                publisher.sends(&[0x62, 2, 0, 9]);
                publisher.reads(bench, 0x70);
            }
        }
        reader.sends(&[0x82, 7, 0, 1, 0, 0, 1, b'#', 2]);
        reader.reads(bench, 0x90);
        for _ in 0..40 {
            publisher.publishes(bench, 1, 2);
        }
        // With RETAIN, at QoS 1 and 2, then those that follow.
        let one = reader.reads(bench, 0x33);
        assert_eq!((one[2], &one[6..]), (b'b', &b"b"[..]));
        let two = reader.reads(bench, 0x35);
        assert_eq!((two[2], &two[6..]), (b'd', &b"d"[..]));
        // Its connection runs the exchanges of both kinds, in one window.
        let mut ids = vec![one[3..5].to_vec(), two[3..5].to_vec()];
        for number in 1..=WINDOW - 2 {
            let live = reader.reads(bench, 0x32);
            assert_eq!(live[6..], number.to_be_bytes());
            ids.push(live[3..5].to_vec());
        }
        for (at, id) in ids.iter().enumerate() {
            assert!(!ids[..at].contains(id), "{ids:?}");
            let kind = if at == 1 { 0x50 } else { 0x40 };
            reader.sends(&[kind, 2, id[0], id[1]]);
        }
        reader.reads(bench, 0x62);
        reader.sends(&[0x70, 2, two[3], two[4]]);
        for number in WINDOW - 1..=40 {
            assert_eq!(reader.takes(bench, 1), number);
        }
        let zero = reader.reads(bench, 0x31);
        assert_eq!((zero[2], &zero[4..]), (b'c', &b"c"[..]));
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == 0);
    });
}

/// A client loses the right to read: it has the messages that it was sent, and
/// one record says how many of the others it lost, those that its connection had
/// and those that waited behind.
#[test]
fn a_client_that_may_no_longer_read_loses_what_it_was_not_sent() {
    with_bench(Served::Threads, ROOM, |bench| {
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        for _ in 0..130 {
            publisher.publishes(bench, 1, 2);
        }
        let rules = AclRules::parse(b"topic write a\n").unwrap();
        bench.runtime.swap_access(Arc::new(AclPolicy::new(rules)));
        for number in 1..=WINDOW {
            assert_eq!(reader.takes(bench, 1), number);
        }
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == 0);
        reader.sends(&[0xc0, 0]);
        reader.reads(bench, 0xd0);
        assert!(reader.packets.is_empty(), "{:?}", reader.packets);
        let lost = bench.records("delivery_discarded");
        let count = |record: &serde_json::Value| {
            assert_eq!(record["reason"], "access_revoked");
            record["messages"].as_str().unwrap().parse::<u16>().unwrap()
        };
        assert_eq!(lost.iter().map(count).sum::<u16>(), 130 - WINDOW);
    });
}

/// No room is left for the messages of a reader that stops. Its publisher goes
/// on, the reader is told to have missed some, though no `max_queued_messages`
/// is set, and has the others.
#[test]
fn a_reader_without_room_is_told_to_have_missed_messages() {
    with_bench(Served::Threads, 6 << 10, |bench| {
        let mut reader = bench.reader(b"reader", ENDS, 1);
        let mut publisher = bench.client(b"publisher", ENDS);
        for _ in 0..80 {
            publisher.publishes(bench, 1, 100);
        }
        assert!(bench.runtime.queue_dropped.pending.len() == 1);
        assert_eq!(bench.records("session_queue_dropped").len(), 1);
        bench.runtime.flush_queue_dropped().unwrap();
        let records = bench.records("session_queue_dropped");
        let dropped = records.iter().map(|record| record["dropped"].as_u64());
        let dropped = dropped.map(Option::unwrap).sum::<u64>() as u16;
        assert!((1..80).contains(&dropped), "{dropped}");
        for number in 1..=80 - dropped {
            assert_eq!(reader.takes(bench, 1), number);
        }
        bench.until(|bench| bench.runtime.owner.memory_lines_taken() == 0);
    });
}
