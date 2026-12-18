//! The gap at the end of an input turn: the transport has recorded the
//! packet it framed heard and cleared `reading`, and has not yet offered
//! the packet to the coordinator's input lane. The socket is empty, no
//! turn is reading, and the coordinator holds no packet: what the peer
//! sent is known only by the record. A deadline charged to the peer and
//! judged in that gap past its instant does not close the peer: the
//! record moved the instant Keep Alive runs from, and the mark a CONNECT
//! deadline is deferred by.
//!
//! Each transport runs on a reactor of the test's own and stops in the
//! gap; the deadline is judged on a frozen clock past it.
use super::*;
use crate::mono::Frozen;
use crate::net::reactor::Reactors;

/// Replaces the transport of `generation` by one on `pool` over a new
/// connection the test made: the client's end.
fn on_pool(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    pool: &Reactors,
) -> TcpStream {
    let (client, socket) = test_connection();
    let io = net::spawn_with_ready_on(
        pool,
        socket,
        runtime.clock.clone(),
        runtime.wake.clone(),
        (runtime.ready_peers.clone(), generation.get()),
        runtime.system_clock,
    )
    .unwrap();
    let previous = std::mem::replace(&mut runtime.peers.get_mut(&generation).unwrap().io, io);
    previous.close();
    runtime.retiring.push(previous);
    client
}

/// A connected peer with Keep Alive 1 whose transport runs on `pool`,
/// its CONNACK read and nothing heard on the wire.
fn quiet_peer(
    runtime: &mut Runtime<'_>,
    pool: &Reactors,
    id: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, previous_client) = peer(runtime);
    drop(previous_client);
    let mut client = on_pool(runtime, generation, pool);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: 1,
                ..connect_packet(id)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    assert!(runtime.peers[&generation].io.last_heard().is_none());
    (generation, client)
}

/// Stops the transport of `generation` at the end of its next input turn
/// that reads and frames a packet, after the record and the clear of
/// `reading`, before the batch is offered to the lane: the receiver says
/// it got there; dropping the guard lets it go on.
fn stop_in_gap(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
) -> (std::sync::mpsc::Receiver<()>, Release) {
    let (reached, in_gap) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    runtime.peers[&generation].io.after_read_turn(move || {
        let _ = reached.send(());
        let _ = released.recv_timeout(PATIENCE);
    });
    (in_gap, Release(release))
}

/// Lets a stopped transport go on when dropped, on return or on unwind.
struct Release(std::sync::mpsc::Sender<()>);

impl Drop for Release {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn closed(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        || runtime.closing_generations.contains_key(&generation)
}

/// Keep Alive's instant before the record, a nanosecond past it.
fn keep_alive_past(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Instant {
    runtime.peers[&generation].last_heard_or_packet(runtime.started)
        + Duration::from_millis(keep_alive_ms(1))
        + Duration::from_nanos(1)
}

/// What the coordinator decides in the gap, judged at `now`: whether it
/// closed the peer, and the instant Keep Alive then runs from.
fn judge_keep_alive(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    now: Instant,
) -> (bool, Instant) {
    runtime
        .peer_deadline_check(generation, now, false, false)
        .unwrap();
    let basis = runtime.peers[&generation].last_heard_or_packet(runtime.started);
    (closed(runtime, generation), basis)
}

/// Serves the run until `client` has read `count` PINGRESPs.
fn pingresps(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
    count: usize,
) {
    for _ in 0..count {
        let deadline = Instant::now() + PATIENCE;
        client.set_nonblocking(true).unwrap();
        while client.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.set_nonblocking(false).unwrap();
        answered(runtime, generation, try_read_frame(client));
    }
}

/// Asserts that `frame` is a PINGRESP; when the connection ended instead,
/// says how the run ended it.
fn answered(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
    frame: std::io::Result<(u8, Vec<u8>)>,
) {
    let peer = runtime.peers.get(&generation);
    let ending = (
        peer.and_then(Peer::closing),
        peer.and_then(Peer::retire_code),
        runtime.closing_generations.contains_key(&generation),
    );
    match frame {
        Ok(frame) => assert_eq!(frame, (0xD0, Vec::new()), "PINGRESP"),
        Err(error) => panic!("no PINGRESP ({error}); the connection's end: {ending:?}"),
    }
}

/// A plain turn: the PINGREQ is recorded and `reading` cleared, the lane
/// not offered it. Keep Alive, judged past the instant it had before the
/// record, now runs from the record: the deadline is not due, and the peer
/// is served.
#[test]
fn keep_alive_judged_after_the_record_of_a_plain_turn_runs_from_it() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = quiet_peer(runtime, &pool, b"gap-plain");
        let past = keep_alive_past(runtime, generation);
        let (in_gap, release) = stop_in_gap(runtime, generation);
        client.write_all(&[0xC0, 0]).unwrap();
        in_gap
            .recv_timeout(PATIENCE)
            .expect("the transport framed the PINGREQ");
        let io = &runtime.peers[&generation].io;
        let heard = io.last_heard().expect("the PINGREQ is recorded heard");
        assert_eq!(io.queued_incoming(), 0, "the lane was offered the PINGREQ");
        let (closed, basis) = {
            let clock = Frozen::at(past.max(Instant::now()));
            judge_keep_alive(runtime, generation, clock.now())
        };
        drop(release);
        assert!(
            !closed,
            "Keep Alive closed a peer whose PINGREQ was recorded heard"
        );
        assert_eq!(basis, heard, "Keep Alive runs from the record");
        pingresps(runtime, generation, &mut client, 1);
    });
}

/// The same gap with the input lane full: the turn reads one packet with
/// no room for it, records it and clears `reading`, and the lane will
/// refuse it (the transport holds it until the coordinator takes the
/// lane's packets). Judged in the gap, Keep Alive runs from the record.
#[test]
fn keep_alive_judged_after_the_record_of_a_packet_the_full_lane_refuses_runs_from_it() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = quiet_peer(runtime, &pool, b"gap-full-lane");
        let past = keep_alive_past(runtime, generation);
        client
            .write_all(&[0xC0, 0].repeat(net::INPUT_SLOTS))
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&generation].io.queued_incoming() < net::INPUT_SLOTS {
            assert!(Instant::now() < deadline, "the lane did not fill");
            thread::sleep(Duration::from_millis(1));
        }
        let first = runtime.peers[&generation].io.heard_mark();
        let (in_gap, release) = stop_in_gap(runtime, generation);
        client.write_all(&[0xC0, 0]).unwrap();
        in_gap
            .recv_timeout(PATIENCE)
            .expect("the transport framed the PINGREQ");
        let io = &runtime.peers[&generation].io;
        assert_ne!(io.heard_mark(), first, "the record moved the mark");
        let heard = io.last_heard().expect("recorded heard");
        assert_eq!(io.queued_incoming(), net::INPUT_SLOTS, "the lane held room");
        let (closed, basis) = {
            let clock = Frozen::at(past.max(Instant::now()));
            judge_keep_alive(runtime, generation, clock.now())
        };
        drop(release);
        assert!(
            !closed,
            "Keep Alive closed a peer whose PINGREQ was recorded heard"
        );
        assert_eq!(basis, heard, "Keep Alive runs from the record");
        pingresps(runtime, generation, &mut client, net::INPUT_SLOTS + 1);
    });
}

/// A TLS turn whose last read completes the PINGREQ (two records, one
/// read each): judged after its record and clear, before the lane is
/// offered the packet, Keep Alive runs from the record.
#[test]
fn keep_alive_judged_after_the_last_read_of_a_tls_turn_runs_from_its_record() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, directory| {
        let (generation, mut client) = tls_test_client_on(runtime, directory, Some(&pool));
        while client.conn.is_handshaking() {
            client.conn.complete_io(&mut client.sock).unwrap();
        }
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"gap-tls")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());
        thread::sleep(Duration::from_millis(50));
        pump(runtime);
        assert!(runtime.peers[&generation].io.last_heard().is_none());
        // The PINGREQ in two records, not yet sent.
        let (mut wire, mut reads) = (Vec::new(), Vec::new());
        for byte in [0xC0u8, 0] {
            client.conn.writer().write_all(&[byte]).unwrap();
            let mut record = Vec::new();
            while client.conn.wants_write() {
                client.conn.write_tls(&mut record).unwrap();
            }
            reads.push(net::ScriptedRead::AtMost(record.len()));
            wire.extend_from_slice(&record);
        }
        runtime.peers[&generation].io.script_reads(&reads);
        let past = keep_alive_past(runtime, generation);
        let (in_gap, release) = stop_in_gap(runtime, generation);
        let before = runtime.peers[&generation].io.socket_reads();
        client.sock.write_all(&wire).unwrap();
        in_gap
            .recv_timeout(PATIENCE)
            .expect("the transport ended a turn that read");
        let io = &runtime.peers[&generation].io;
        let read = io.socket_reads() - before;
        let heard = io.last_heard().expect("the PINGREQ is recorded heard");
        assert_eq!(io.queued_incoming(), 0, "the lane was offered the PINGREQ");
        let (closed, basis) = {
            let clock = Frozen::at(past.max(Instant::now()));
            judge_keep_alive(runtime, generation, clock.now())
        };
        drop(release);
        assert!(read >= 2, "{read} reads: the records took one each");
        assert!(
            !closed,
            "Keep Alive closed a peer whose PINGREQ was recorded heard"
        );
        assert_eq!(basis, heard, "Keep Alive runs from the record");
        let deadline = Instant::now() + PATIENCE;
        client.sock.set_nonblocking(true).unwrap();
        while client.sock.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.sock.set_nonblocking(false).unwrap();
        answered(runtime, generation, try_read_frame(&mut client));
    });
}

/// The CONNECT deadline in the gap of the turn that framed the CONNECT:
/// recorded, not yet in the lane, the CONNECT is received; the deadline,
/// judged a nanosecond past its instant, is deferred (the mark is not 0
/// and the deferral's grace has not begun), and the CONNECT, once taken,
/// is answered.
#[test]
fn the_connect_deadline_judged_after_the_record_of_the_connect_defers() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, previous_client) = accepted_peer(runtime);
        drop(previous_client);
        let mut client = on_pool(runtime, generation, &pool);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let (in_gap, release) = stop_in_gap(runtime, generation);
        client
            .write_all(&connect_v311(b"gap-connect", true))
            .unwrap();
        in_gap
            .recv_timeout(PATIENCE)
            .expect("the transport framed the CONNECT");
        let io = &runtime.peers[&generation].io;
        assert!(io.last_heard().is_some(), "the CONNECT is recorded heard");
        assert_eq!(io.queued_incoming(), 0, "the lane was offered the CONNECT");
        runtime
            .peer_deadline_check(
                generation,
                accepted + CONNECT_DEADLINE + Duration::from_nanos(1),
                false,
                false,
            )
            .unwrap();
        let closed = closed(runtime, generation);
        drop(release);
        assert!(
            !closed,
            "the CONNECT deadline closed a peer whose CONNECT was recorded heard"
        );
        let deadline = Instant::now() + PATIENCE;
        client.set_nonblocking(true).unwrap();
        while client.peek(&mut [0u8; 1]).is_err() && Instant::now() < deadline {
            pump(runtime);
            thread::sleep(Duration::from_millis(1));
        }
        client.set_nonblocking(false).unwrap();
        assert_eq!(read_frame(&mut client), (0x20, vec![0, 0]), "CONNACK");
    });
}
