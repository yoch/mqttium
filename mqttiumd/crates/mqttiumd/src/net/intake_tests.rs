//! What plain transports read, and what they leave in their sockets, when the
//! packets that arrive share a room.

use super::intake::ROOM_NEEDED;
use super::room::{Held, Holder, OWN, Verdict};
use super::tests::{input_ended, manual_task, socket_pair, tracked};
use super::*;
use crate::session_time::testing::system;
use mqttiumd_contract::packet::Qos;
use std::thread;

/// The head of a PUBLISH whose body has `length` bytes, and `sent` of them.
fn announced(length: usize, sent: usize) -> Vec<u8> {
    let mut bytes = vec![0x30];
    let mut rest = length;
    while rest > 0 {
        let low = (rest % 128) as u8;
        rest /= 128;
        bytes.push(if rest > 0 { low | 0x80 } else { low });
    }
    bytes.resize(bytes.len() + sent, 0);
    bytes
}

pub(super) fn whole(length: usize) -> Vec<u8> {
    announced(length, length)
}

/// Packets that fill the lane, a long one that waits for a place there, and
/// `BEHIND` bytes that nothing takes meanwhile.
pub(super) fn stopped_behind(length: usize) -> Vec<u8> {
    let mut bytes = [0xC0, 0].repeat(INPUT_SLOTS);
    bytes.extend(whole(length));
    bytes.extend([0xC0, 0].repeat(BEHIND / 2));
    bytes
}

pub(super) const BEHIND: usize = 16;

pub(super) fn limits(limit: usize) -> (TransportLimits, Arc<InputRoom>) {
    limits_for(limit, PACKET_ROOM)
}

pub(super) fn limits_for(limit: usize, longest: usize) -> (TransportLimits, Arc<InputRoom>) {
    let room = Arc::new(InputRoom::new(limit, longest));
    let limits = TransportLimits {
        room: Some(Arc::clone(&room)),
        ..TransportLimits::DEFAULT
    };
    (limits, room)
}

/// A transport that the test runs, turn by turn, and its client.
struct Side {
    task: Task,
    connection: Connection,
    peer: TcpStream,
    scratch: ReactorScratch,
}

impl Side {
    /// One whose session is open.
    fn new(limits: &TransportLimits) -> Self {
        let mut side = Self::before_its_connect(limits);
        side.connection = side.connection.opened();
        side.connection.open_input(0);
        side
    }

    fn before_its_connect(limits: &TransportLimits) -> Self {
        let (server, peer) = socket_pair();
        let pool = Reactors::shared().unwrap();
        let (_, connection) =
            open_with(pool, server, Wake::new(), None, Wire::Tcp, limits).unwrap();
        Self {
            task: manual_task(&connection),
            connection,
            peer,
            scratch: ReactorScratch::new(),
        }
    }

    /// The client sends `bytes`, and the transport reads what it may.
    fn sends(&mut self, bytes: &[u8]) {
        self.peer.write_all(bytes).unwrap();
        self.task.readable(false);
        self.runs();
    }

    /// Runs the task until it has nothing to do. The bytes sent on the
    /// loopback are in the socket when the write returns.
    fn runs(&mut self) -> Turn {
        loop {
            let turn = self.task.turn(&mut self.scratch).unwrap();
            if !turn.progress {
                return turn;
            }
        }
    }

    /// The client sends no more, or `resets` its connection. The poll says both.
    fn ends_its_input(&mut self, resets: bool) {
        if resets {
            let peer = std::mem::replace(&mut self.peer, socket_pair().1);
            let now = Some(Duration::ZERO);
            socket2::SockRef::from(&peer).set_linger(now).unwrap();
        } else {
            self.peer.shutdown(std::net::Shutdown::Write).unwrap();
        }
        self.task.readable(true);
        self.task.input_closed();
    }

    fn holds(&self) -> Held {
        self.task.core.held()
    }

    /// The bytes that the transport has read.
    fn read(&self) -> usize {
        self.task.parser.consumed + self.task.leftover.as_deref().map_or(0, Leftover::len)
    }

    /// Both the transport and the core are done with the connection.
    fn ends(self) {
        Box::new(self.task).finish("cancelled");
        drop(self.connection);
    }

    /// The core takes the packets of the lane: their first bytes.
    fn takes(&self) -> Vec<u8> {
        let mut lane = VecDeque::new();
        self.connection.drain_incoming(&mut lane, INPUT_SLOTS);
        let firsts = lane.into_iter().map(|item| match item {
            Incoming::Packet { first, .. } => first,
            other => panic!("{other:?}"),
        });
        firsts.collect()
    }
}

/// A long packet takes nothing from the others before it has filled what is
/// its own, and then all its length at once. Whole, it is counted until the
/// core gives it back.
#[test]
fn a_packet_takes_room_once_its_own_is_full() {
    const LENGTH: usize = 20_000;
    let (limits, room) = limits(50_000);
    let mut side = Side::new(&limits);
    side.sends(&announced(LENGTH, 0));
    side.sends(&[0; 1_000]);
    assert_eq!((side.holds().room, room.count()), (0, 0));
    side.sends(&[0; 1_044]);
    assert_eq!((side.read(), side.holds().room), (OWN, LENGTH + 4));
    assert_eq!(room.count(), LENGTH + 4 - OWN);
    side.sends(&vec![0; LENGTH - 2_044]);
    assert_eq!(
        side.holds(),
        Held {
            whole: LENGTH + 4,
            came: LENGTH as u64 + 4,
            ..Held::default()
        }
    );
    assert_eq!(room.count(), LENGTH + 4 - OWN);
    assert_eq!(side.takes(), [0x30]);
    assert_eq!(room.count(), LENGTH + 4 - OWN);
    side.connection
        .settle_input(LENGTH as u32 + 4, Owes::Nothing);
    assert_eq!(room.count(), 0);
}

/// Where the first of two packets is cut in `counts_each_byte_once`: nowhere,
/// in its header, or in its body.
pub(super) const COUNTED_ONCE: [usize; 3] = [0, 1, 700];

/// The transport of `connection` reads what `sends` sends it: two packets, the
/// first whole at once unless it is cut at `cut`, the start of the second behind
/// it. What it holds is their bytes, each once, then nothing when the core has
/// given them back.
pub(super) fn counts_each_byte_once(
    connection: &Connection,
    cut: usize,
    mut sends: impl FnMut(&[u8]),
) {
    const BEGUN: usize = 100;
    let packet = whole(900);
    let length = packet.len();
    let held = |read: usize, whole: usize| {
        let expected = Held {
            read,
            whole,
            came: (read + whole) as u64,
            ..Held::default()
        };
        assert_eq!(connection.core.held(), expected, "cut at {cut}");
    };
    if cut > 0 {
        sends(&packet[..cut]);
    }
    sends(&[&packet[cut..], &packet[..BEGUN]].concat());
    held(BEGUN, length);
    sends(&packet[BEGUN..]);
    held(0, 2 * length);
    connection.settle_input(2 * length as u32, Owes::Nothing);
    assert_eq!(connection.held_input(), 0, "cut at {cut}");
}

/// Each byte counts once, whether the parser takes a packet in one look or as
/// its bytes come, and so do those that wait behind it.
#[test]
fn each_byte_counts_once_however_its_packet_is_taken() {
    let (limits, _room) = limits(50_000);
    for cut in COUNTED_ONCE {
        let mut side = Side::new(&limits);
        let Side {
            task,
            connection,
            peer,
            scratch,
        } = &mut side;
        counts_each_byte_once(connection, cut, |bytes| {
            peer.write_all(bytes).unwrap();
            task.readable(false);
            while task.turn(scratch).unwrap().progress {}
        });
        side.ends();
    }
}

/// What was read at once is kept until its last byte is taken, and counts until
/// then: a client that is stopped near its end holds all of it.
#[test]
fn a_read_counts_until_its_last_byte_is_taken() {
    const LENGTH: usize = 20_000;
    let (limits, room) = limits(50_000);
    let mut side = Side::new(&limits);
    side.sends(&stopped_behind(LENGTH));
    let left = side.task.leftover.as_deref().unwrap();
    let kept = left.bytes.capacity();
    assert_eq!((left.len(), kept > LENGTH), (BEHIND, true));
    assert_eq!(side.holds().read, kept);
    assert_eq!(room.count(), LENGTH + 4 + kept - OWN);
    side.takes();
    side.runs();
    assert_eq!((side.holds().read, room.count()), (0, LENGTH + 4 - OWN));
    side.ends();
}

/// A packet without room is left in its socket, for as long as it takes, and
/// its time does not run. It is read to its end once the core gives room back.
#[test]
fn a_packet_without_room_is_read_no_further_until_it_has_some() {
    let (limits, room) = limits(50_000);
    let mut first = Side::new(&limits);
    first.sends(&whole(45_000));
    let mut waits = Side::new(&limits);
    waits.sends(&announced(30_000, 1_000));
    assert!(waits.task.parser.deadline().is_some());
    assert!(!room.is_short());
    waits.sends(&[0; 29_000]);
    assert!(room.is_short());
    assert_eq!((waits.read(), waits.holds().room), (OWN, 0));
    assert_eq!(waits.task.parser.deadline(), None);
    // The first of the line looks at the room, and nothing else ends it.
    let deadline = waits.runs().deadline.unwrap() - Instant::now();
    assert!(deadline <= Duration::from_secs(5), "{deadline:?}");
    first.connection.settle_input(45_004, Owes::Nothing);
    assert_eq!(waits.holds().room, 30_004);
    waits.runs();
    assert_eq!(waits.takes(), [0x30]);
    assert_eq!(room.count(), 30_004 - OWN);
    assert!(!room.is_short());
}

/// A client that ends while its packet waits for room is known at once, and the
/// others keep theirs, if that packet can never be whole. If all of it has come,
/// it waits as before, and is read to its end once there is room: what is behind
/// it may be a DISCONNECT.
#[test]
fn a_client_that_ends_in_a_packet_without_room_does_not_wait_for_it() {
    // What has come of the packet is in the socket, or in the hands of the transport.
    let ends = [1, 20_000].into_iter().flat_map(|lacks| {
        let sent = announced(30_000, 30_000 - lacks);
        [
            (OWN, false),
            (OWN, true),
            (sent.len(), false),
            (sent.len(), true),
        ]
        .map(|(read, resets)| (lacks, sent.clone(), read, resets))
    });
    for (lacks, sent, read, resets) in ends {
        let (_first, mut waits, room) = one_waits_for_the_other(&sent, read);
        waits.ends_its_input(resets);
        let end = loop {
            match waits.task.turn(&mut waits.scratch) {
                Ok(turn) if turn.progress => {}
                Ok(_) => break None,
                Err(code) => break Some(code),
            }
        };
        assert_eq!(end, resets.then_some("read_io"), "{lacks}, {read}");
        if resets {
            // The transport ends, and leaves the room.
            continue;
        }
        input_ended(&waits.connection, "truncated_packet");
        assert_eq!((waits.holds().read, waits.holds().room), (0, 0));
        assert!(!room.is_short());
        assert_eq!(room.count(), 45_004 - OWN);
    }
    let bytes = [whole(30_000), vec![0xe0, 0]].concat();
    let (first, mut waits, room) = one_waits_for_the_other(&bytes, OWN);
    waits.ends_its_input(false);
    waits.runs();
    assert_eq!(waits.connection.queued_incoming(), 0);
    assert!(room.is_short());
    first.connection.settle_input(45_004, Owes::Nothing);
    waits.runs();
    let mut lane = VecDeque::new();
    waits.connection.drain_incoming(&mut lane, INPUT_SLOTS);
    let firsts = lane.iter().map(|item| match item {
        Incoming::Packet { first, .. } => Ok(*first),
        Incoming::InputEnded { code } => Err(*code),
        other => panic!("{other:?}"),
    });
    assert_eq!(firsts.collect::<Vec<_>>(), [Ok(0x30), Ok(0xe0), Err("eof")]);
}

/// A client that has a packet of 45,000 bytes in a room of 50,000, and one that
/// has sent `bytes`, which wait for it. Its transport has `read` some.
fn one_waits_for_the_other(bytes: &[u8], read: usize) -> (Side, Side, Arc<InputRoom>) {
    let (limits, room) = limits(50_000);
    let mut first = Side::new(&limits);
    first.sends(&whole(45_000));
    let mut waits = Side::new(&limits);
    waits.sends(&bytes[..read]);
    assert!(room.is_short());
    waits.sends(&bytes[read..]);
    assert_eq!((waits.read(), waits.holds().room), (read, 0));
    (first, waits, room)
}

/// Whatever the room, the shortest packets are read, one that waits included
/// if they come before it. A client that has filled what is its own is not
/// left without its PUBREL, nor its PINGREQ.
#[test]
fn a_short_pubrel_is_read_though_the_room_is_short() {
    let (limits, room) = limits(50_000);
    let mut first = Side::new(&limits);
    first.sends(&whole(51_000));
    let mut waits = Side::new(&limits);
    waits.sends(&announced(30_000, 3_000));
    assert!(room.is_short());
    let before = room.count();
    let mut side = Side::new(&limits);
    side.sends(&whole(2_040));
    assert_eq!(side.holds().whole, 2_043);
    let mut bytes = [[0xc0, 0]; 9].concat();
    bytes.extend([0x62, 2, 0, 7]);
    // A PUBREL with its reason and an empty list of properties, then a message.
    bytes.extend([0x62, 4, 0, 8, 0, 0]);
    bytes.extend(whole(100));
    side.sends(&bytes);
    let mut expected = vec![0x30];
    expected.extend([0xc0; 9]);
    expected.extend([0x62, 0x62]);
    assert_eq!(side.takes(), expected);
    assert_eq!(side.holds().whole, 2_043);
    // The message waits, with no more than the start that tells what it is.
    assert!(side.read() <= 2_043 + 18 + 4 + 6 + 9);
    assert!(room.count() - before <= 9);
    side.connection.settle_input(2_043, Owes::Nothing);
    side.runs();
    assert_eq!(side.takes(), [0x30]);
    // So does one behind an answer that fills what is its own.
    side.connection.settle_answers(102, 2_043, Owes::Nothing);
    side.sends(&whole(100));
    assert!(side.takes().is_empty());
    side.connection.settle_answers(0, 0, Owes::Nothing);
    side.runs();
    assert_eq!(side.takes(), [0x30]);
}

/// With properties, a PUBREL can be as long as any packet, and waits as one.
#[test]
fn a_pubrel_with_long_properties_asks_for_room() {
    let (limits, room) = limits(50_000);
    let mut first = Side::new(&limits);
    first.sends(&whole(51_000));
    let mut waits = Side::new(&limits);
    waits.sends(&announced(30_000, 3_000));
    assert!(room.is_short());
    let mut side = Side::new(&limits);
    side.sends(&whole(1_990));
    let mut pubrel = whole(3_000);
    pubrel[0] = 0x62;
    side.sends(&pubrel);
    assert_eq!(side.takes(), [0x30]);
    assert!(side.holds().all() <= OWN + 9, "{:?}", side.holds());
    first.connection.settle_input(51_004, Owes::Nothing);
    side.runs();
    assert_eq!(side.takes(), [0x62]);
    // It is no progress of its client.
    assert_eq!(side.holds().came, 1_993);
}

/// While the room is short, a transport reads no further than what is its own;
/// else a read takes 32 KiB.
#[test]
fn nobody_reads_ahead_while_the_room_is_short() {
    let (limits, room) = limits(50_000);
    let flow = whole(500).repeat(60);
    let mut ahead = Side::new(&limits);
    ahead.sends(&flow);
    assert!(ahead.holds().all() > 10 * OWN, "{:?}", ahead.holds());
    ahead.ends();
    assert_eq!(room.count(), 0);
    let mut first = Side::new(&limits);
    first.sends(&whole(45_000));
    let mut waits = Side::new(&limits);
    waits.sends(&announced(30_000, 3_000));
    assert!(room.is_short());
    let mut side = Side::new(&limits);
    side.sends(&flow);
    assert!(side.holds().all() <= OWN + 9, "{:?}", side.holds());
}

/// A client that keeps its packet unended while others wait is told after five
/// seconds, though its task sleeps, and its connection ends with a reason of
/// its own. The next of the line goes on.
#[test]
fn a_silent_client_ends_when_others_need_its_room() {
    let pool = Reactors::new(2).unwrap();
    let (limits, room) = limits(50_000);
    let send = |length: usize| {
        let (server, mut peer) = socket_pair();
        let connection = spawn_plain_on_pool(
            &pool,
            server,
            system(),
            Wake::new(),
            None,
            SHORT_RESTS_SUPPORTED,
            false,
            limits.clone(),
            Plain,
        )
        .unwrap();
        connection.open_input(0);
        peer.write_all(&announced(length, 3_000)).unwrap();
        (connection, peer)
    };
    let until = |what: &str, done: &dyn Fn() -> bool| {
        let end = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < end, "{what}: {} bytes", room.count());
            thread::sleep(Duration::from_millis(1));
        }
    };
    let given = |connection: &Connection| connection.core.held().room;
    let (silent, _silent) = send(40_000);
    until("the first has room", &|| given(&silent) != 0);
    // It does not fit, and nothing can come back: it goes past the limit.
    let (past, _past) = send(30_000);
    until("the next goes past the limit", &|| given(&past) != 0);
    let started = Instant::now();
    let (waits, _waits) = send(10_000);
    until("the last one waits", &|| waits.core.held().read != 0);
    assert_eq!(given(&waits), 0);
    until("the last one has room", &|| given(&waits) != 0);
    let took = started.elapsed();
    let expected = Duration::from_secs(5);
    assert!(
        took + Duration::from_millis(100) >= expected && took < 2 * expected,
        "after {took:?}"
    );
    input_ended(&silent, ROOM_NEEDED);
    assert_eq!((past.queued_incoming(), waits.queued_incoming()), (0, 0));
    assert_eq!(room.count(), 30_004 + 10_003 - 2 * OWN);
}

/// The end of a connection whose room others need comes behind the packets that
/// it sent, which the store takes; but at once if these wait for its client,
/// whose lane may stay full for ever, if a long answer does, or if its input has
/// ended.
#[test]
fn an_end_for_room_comes_behind_what_the_store_takes() {
    // What the core waits for, whether the socket takes what is written, the
    // long answers, and whether the input has ended.
    for (owed, takes, unread, ended, at_once) in [
        (Owes::Nothing, true, 0, false, false),
        (Owes::Nothing, false, 0, false, false),
        (Owes::Reading, true, 0, false, false),
        (Owes::Reading, false, 0, false, true),
        (Owes::Pubrel, true, 0, false, true),
        (Owes::Nothing, true, 500, false, true),
        (Owes::Nothing, true, 0, true, true),
    ] {
        let (limits, room) = limits(50_000);
        let mut side = Side::new(&limits);
        let packets = if ended {
            INPUT_SLOTS - 1
        } else {
            INPUT_SLOTS + 1
        };
        side.sends(&whole(1_000).repeat(packets));
        if ended {
            side.peer.shutdown(std::net::Shutdown::Write).unwrap();
            side.task.readable(true);
            side.runs();
        } else {
            side.sends(&announced(3_000, 2_100));
        }
        assert_eq!(side.connection.queued_incoming(), INPUT_SLOTS);
        side.connection.settle_answers(0, unread, owed);
        if !takes {
            // Its one attempt of each turn from now on.
            let refusals = [ScriptedWrite::WouldBlock; 16];
            side.connection.script_writes(&refusals);
            let answer = tracked(1, &[0x40, 2, 0, 1]);
            side.connection.try_send_outgoing(answer).unwrap();
            side.runs();
        }
        let waits = owed == Owes::Pubrel || owed == Owes::Reading && !takes;
        assert_eq!(side.holds().stuck, waits);
        side.task.core.tell(Verdict::Over);
        if at_once {
            let ended = side.task.turn(&mut side.scratch);
            assert_eq!(ended.err(), Some(ROOM_NEEDED));
        } else {
            side.runs();
            assert_eq!(side.holds().read, 0);
            assert_eq!(side.takes().len(), INPUT_SLOTS);
            side.runs();
            let mut lane = VecDeque::new();
            side.connection.drain_incoming(&mut lane, INPUT_SLOTS);
            assert!(matches!(lane.pop_front(), Some(Incoming::Packet { .. })));
            assert!(matches!(
                lane.pop_front(),
                Some(Incoming::InputEnded { code: ROOM_NEEDED })
            ));
        }
        // All its room comes back when both have left it.
        Box::new(side.task).finish("cancelled");
        assert_ne!(room.count(), 0);
        drop(side.connection);
        assert_eq!(room.count(), 0);
    }
}

/// A CONNECT, whatever is in it, whose body has `length` bytes.
pub(super) fn connect(length: usize) -> Vec<u8> {
    let mut bytes = whole(length);
    bytes[0] = 0x10;
    bytes
}

/// A CONNECT counts beyond the bytes of its connection, apart from the other
/// packets, as it comes; and until its session is open. It never waits.
#[test]
fn a_connect_takes_its_own_room_as_it_comes() {
    let (limits, room) = limits_for(4_000, 3_000);
    let mut full = Side::new(&limits);
    full.sends(&whole(2_900).repeat(2));
    let mut waits = Side::new(&limits);
    waits.sends(&announced(2_900, 2_500));
    assert!(room.is_short());
    let mut side = Side::before_its_connect(&limits);
    let bytes = connect(5_000);
    side.sends(&bytes[..1_000]);
    assert_eq!(room.connects(), 0);
    side.sends(&bytes[1_000..3_000]);
    assert!((3_000 - OWN..=5_003 - OWN).contains(&room.connects()));
    side.sends(&bytes[3_000..]);
    assert_eq!(side.takes(), [0x10]);
    assert_eq!((room.connects(), side.holds().whole), (5_003 - OWN, OWN));
    side.connection.open_input(OWN as u32);
    assert_eq!((room.connects(), side.holds().whole), (0, 0));
}

/// The CONNECT that would pass the room of all of them ends its connection at
/// once. The others keep theirs, until they end too.
#[test]
fn a_connect_without_room_ends_its_connection() {
    // Two of the longest packets.
    let (limits, room) = limits_for(20_000, 3_000);
    let mut sides = [(); 2].map(|()| Side::before_its_connect(&limits));
    for side in &mut sides {
        side.sends(&connect(5_000));
    }
    assert_eq!(room.connects(), 2 * (5_003 - OWN));
    let mut last = Side::before_its_connect(&limits);
    last.peer.write_all(&connect(5_000)[..3_000]).unwrap();
    last.task.readable(false);
    let failure = (0..10).find_map(|_| last.task.turn(&mut last.scratch).err());
    assert_eq!(failure, Some("connect_room_full"));
    last.ends();
    assert_eq!(room.connects(), 2 * (5_003 - OWN));
    let [one, two] = sides;
    one.ends();
    assert_eq!(room.connects(), 5_003 - OWN);
    // The core keeps the CONNECT of a transport that has ended.
    Box::new(two.task).finish("cancelled");
    assert_eq!(room.connects(), 5_003 - OWN);
    drop(two.connection);
    assert_eq!(room.connects(), 0);
}

/// What a client sends behind its CONNECT has the bytes of its connection
/// alone until the session is open.
#[test]
fn what_follows_a_connect_waits_for_its_session() {
    let (limits, room) = limits(50_000);
    let mut side = Side::before_its_connect(&limits);
    let mut bytes = connect(100);
    bytes.extend([0xc0, 0]);
    bytes.extend(whole(10_000));
    side.sends(&bytes);
    assert_eq!(side.takes(), [0x10, 0xc0]);
    assert_eq!((side.read(), room.count()), (2 + OWN, 0));
    assert!(!room.is_short());
    assert_eq!(side.runs().deadline, None);
    side.connection.open_input(102);
    side.runs();
    assert_eq!(side.takes(), [0x30]);
    assert_eq!(side.holds().whole, 10_003);
}

/// A client whose bytes are left unread may be blocked in its send: its time to
/// read stops, unless that waits for the client itself, and starts again once it
/// is read. So does its Keep Alive then, if it is in the middle of a packet.
#[test]
fn a_client_that_is_not_read_has_its_time_when_it_is() {
    let (limits, _) = limits(50_000);
    let mut full = Side::new(&limits);
    full.sends(&whole(45_000));
    let mut side = Side::new(&limits);
    side.sends(&[0xc0, 0]);
    let began = Instant::now();
    // From when its time to read counts, for a write that has not moved since
    // it began.
    let reads = |side: &Side| {
        thread::sleep(Duration::from_millis(5));
        side.task.core.write_limit(began) - limits.write
    };
    let heard = |side: &Side| side.connection.last_heard().unwrap();
    assert_eq!(reads(&side), began);
    // In the line, whatever it owes.
    side.sends(&announced(30_000, 29_000));
    let before = heard(&side);
    for owed in [Owes::Nothing, Owes::Reading, Owes::Pubrel] {
        side.connection.settle_input(0, owed);
        let line = reads(&side);
        assert!(line > began && reads(&side) > line);
        assert!(side.connection.leaves_unread());
    }
    assert_eq!(heard(&side), before);
    side.connection.settle_input(0, Owes::Nothing);
    full.connection.settle_input(45_004, Owes::Nothing);
    side.runs();
    assert!(!side.connection.leaves_unread());
    let read = reads(&side);
    assert!(heard(&side) > before && read > began);
    assert_eq!(reads(&side), read);
    // Its lane is full, first for want of the core.
    let mut rest = vec![0; 1_000];
    rest.extend([0xc0, 0].repeat(INPUT_SLOTS));
    side.sends(&rest);
    assert_eq!(side.connection.queued_incoming(), INPUT_SLOTS);
    let lane = reads(&side);
    assert!(lane > read && reads(&side) > lane);
    assert!(side.connection.leaves_unread());
    // It has a long answer to read, and what it sent waits for the core.
    side.connection.settle_answers(0, 500, Owes::Nothing);
    let lane = reads(&side);
    assert!(reads(&side) > lane);
    side.connection.settle_answers(0, 0, Owes::Nothing);
    for owed in [Owes::Reading, Owes::Pubrel] {
        side.connection.settle_input(0, owed);
        let owes = reads(&side);
        assert!(owes > read);
        assert_eq!(reads(&side), owes);
        assert!(side.connection.leaves_unread());
    }
    // Its last packet has waited in our hands: its Keep Alive starts again as
    // it is taken up, and goes on.
    let before = heard(&side);
    side.takes();
    side.runs();
    assert!(!side.connection.leaves_unread());
    let taken_up = heard(&side);
    assert!(taken_up > before);
    side.runs();
    assert_eq!(heard(&side), taken_up);
    // The core ends the connection: it has little time, from its last byte.
    side.task.core.mark_closing();
    assert_eq!(
        side.task.core.write_limit(began),
        began + SHORT_WRITE_TIMEOUT.min(limits.write)
    );
}

/// An acknowledgement that the transport takes for itself holds no room once it
/// is read. Any other does until the core has judged it.
#[test]
fn an_acknowledgement_of_an_exchange_of_the_connection_gives_its_room_back() {
    let (limits, _room) = limits(64 * 1024);
    let mut side = Side::new(&limits);
    side.connection.run_exchanges(codec::Version::V5, 1);
    let message = window_tests::message(1, Qos::AtLeastOnce, 1, false);
    side.connection.try_send_outgoing(message).unwrap();
    side.runs();
    // With a Reason String of 40 letters.
    let mut puback = vec![0x40, 47, 0, 1, 0, 43, 0x1f, 0, 40];
    puback.resize(49, b'r');
    side.sends(&puback);
    assert_eq!((side.takes(), side.holds().whole), (vec![], 0));
    side.sends(&puback);
    assert_eq!((side.takes(), side.holds().whole), (vec![0x40], 49));
}
