//! The length of a turn that reads: it ends as one that writes does, and its
//! task comes back though the socket has no new event to give.

use super::*;
use crate::session_time::testing::system;
use std::net::TcpListener;

/// What a socket holds before a turn, if the peer still sends as much: more
/// than one may read.
pub(super) const PLENTY: usize = TURN_BYTES + READ_BUFFER + 8 * 1024;

/// The two ends of a connection, the first with room for `PLENTY`.
pub(super) fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    socket2::SockRef::from(&server)
        .set_recv_buffer_size(1 << 20)
        .unwrap();
    (server, peer)
}

/// A PUBLISH of `size` bytes at QoS 0, its header included.
fn publish(size: usize) -> Vec<u8> {
    let mut packet = vec![0x30];
    let mut rest = size - 4;
    for more in [0x80, 0x80, 0] {
        packet.push(u8::try_from(rest & 0x7f).unwrap() | more);
        rest >>= 7;
    }
    assert_eq!(rest, 0, "a longer header");
    packet.extend([0, 1, b't']);
    packet.extend((packet.len()..size).map(|at| (at % 251) as u8));
    packet
}

/// Waits until `stream` holds `bytes` that nobody has read.
pub(super) fn arrived(stream: &TcpStream, bytes: usize) {
    let mut seen = vec![0; bytes];
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let held = stream.peek(&mut seen).unwrap_or(0);
        if held == bytes {
            return;
        }
        assert!(Instant::now() < end, "the socket holds {held} of {bytes}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Runs a task turn by turn over `count` packets of `size` bytes, the socket
/// never short of them. Returns how many turns it took.
fn read_in_turns(count: usize, size: usize) -> usize {
    let (server, mut peer) = pair();
    let (_, connection) = open(server, Wake::new(), None, false).unwrap();
    connection.open_input(0);
    let mut task = Task {
        core: Arc::clone(&connection.core),
        framing: Plain,
        clock: system(),
        leftover: None,
        parser: Parser::default(),
        stalled: None,
        active: None,
        read_owed: true,
        short_rests: true,
        may_hold_wakes: false,
        watermark: Watermark::default(),
        paused: None,
    };
    let packet = publish(size);
    let sent = packet.repeat(count);
    let total = sent.len();
    let sender = std::thread::spawn(move || {
        peer.write_all(&sent).unwrap();
        peer
    });
    let mut scratch = ReactorScratch::new();
    let mut packets = VecDeque::new();
    let (mut read, mut turns) = (0, 0);
    while packets.len() < count {
        arrived(&task.core.stream, PLENTY.min(total - read));
        let done = task.turn(&mut scratch).unwrap();
        turns += 1;
        assert!(turns < 100, "{read} of {total} bytes after {turns} turns");
        let kept = task.leftover.as_ref();
        let kept = kept.map_or(0, |rest| rest.bytes.len() - rest.start);
        let now = task.parser.consumed + kept;
        let most = TURN_BYTES + READ_BUFFER;
        assert!(now - read < most, "one turn read {} bytes", now - read);
        read = now;
        connection.drain_incoming(&mut packets, INPUT_SLOTS);
        if read < total {
            assert!(done.progress && !done.settled, "{done:?} at {read}");
            assert_eq!(
                task.parser.deadline(),
                None,
                "the peer has the time of a packet that the broker has not read"
            );
        }
    }
    drop(sender.join().unwrap());
    assert_eq!(packets.len(), count);
    for received in packets {
        let Incoming::Packet { first, body, .. } = received else {
            panic!("{received:?}");
        };
        assert_eq!(first, 0x30);
        assert!(body[..] == packet[4..], "another content");
    }
    turns
}

/// A turn that reads ends at `TURN_BYTES`, but for the rest of one read.
#[test]
fn a_turn_that_reads_is_no_longer_than_one_that_writes() {
    let turns = read_in_turns(64, 64 * 1024);
    assert!(turns >= 14, "{turns} turns for 4 MiB");
}

/// The rule holds inside a packet too, whose room is as large as what has
/// arrived of it; and its client is not silent while its bytes wait. The packet
/// is the longest that the broker takes.
#[test]
fn a_message_longer_than_a_turn_arrives_whole() {
    let turns = read_in_turns(1, MAX_PACKET_BYTES);
    assert!(turns >= 4, "{turns} turns for {MAX_PACKET_BYTES} bytes");
}

/// The bytes that a turn leaves are all in the socket: the peer sends no more,
/// and no event will tell of them.
#[test]
fn a_turn_that_ends_on_its_bytes_comes_back_without_an_event() {
    const SIZE: usize = 56 * 1024;
    // The bytes of a turn end the owner's pass, as they do in the broker.
    reactor::count_reads_for_test();
    let owner = Reactors::inline_for_test();
    let threads = Reactors::new(1).unwrap();
    for (pool, owned) in [(&owner.0, true), (&threads, false)] {
        let pass = |bound| {
            if owned {
                owner.pass(bound);
            } else {
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        let (server, mut peer) = pair();
        let seen = server.try_clone().unwrap();
        let connection = spawn_plain_on_pool(
            pool,
            server,
            system(),
            Wake::new(),
            None,
            true,
            false,
            TransportLimits::DEFAULT,
            Plain,
        )
        .unwrap();
        let end = Instant::now() + Duration::from_secs(10);
        while !connection.core.link.rests() {
            assert!(Instant::now() < end, "the task does not rest");
            pass(Duration::from_millis(1));
        }
        // Nothing is read until the socket holds all.
        connection.hold_input_for_test(true);
        peer.write_all(&publish(SIZE).repeat(5)).unwrap();
        arrived(&seen, 5 * SIZE);
        connection.hold_input_for_test(false);
        let mut packets = VecDeque::new();
        if owned {
            pass(Duration::from_secs(5));
            connection.drain_incoming(&mut packets, INPUT_SLOTS);
            assert_eq!(packets.len(), 4, "those of the first turn");
        }
        let mut passes = 0;
        while packets.len() < 5 {
            passes += 1;
            assert!(
                passes < if owned { 20 } else { 5_000 },
                "{} of 5 packets, and nothing brings the task back",
                packets.len()
            );
            pass(Duration::ZERO);
            connection.drain_incoming(&mut packets, INPUT_SLOTS);
        }
        drop(peer);
    }
}
