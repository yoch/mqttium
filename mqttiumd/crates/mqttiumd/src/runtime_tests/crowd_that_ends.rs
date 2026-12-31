//! Many connections that end at once are visited by shares: the packet of
//! another client does not wait for all of them (`runtime::ended`).
use super::*;

/// The connections that end, those that are a crowd, and the share of a pass.
const GONE: usize = 12;
const CROWD: usize = 8;
const SHARE: usize = 3;

/// A connected client, `GONE` others that have left and that no pass has
/// visited since, and the request of the client behind them.
fn crowd(runtime: &mut Runtime<'_>) -> TcpStream {
    (runtime.visits.ended.crowd, runtime.visits.ended.share) = (CROWD, SHARE);
    let mut connected = |name: &[u8]| {
        let (generation, mut socket) = peer(runtime);
        runtime.connect(generation, connect_packet(name)).unwrap();
        assert_eq!(served_frame(runtime, &mut socket).0, 0x20);
        (generation, socket)
    };
    let (client, mut socket) = connected(b"stays");
    let (gone, clients): (Vec<_>, Vec<_>) = (0..GONE).map(|n| connected(&[b'a' + n as u8])).unzip();
    until(runtime, |r| r.pending_peers.is_empty());
    drop(clients);
    let deadline = Instant::now() + PATIENCE;
    let waits = |all: &dyn Fn() -> bool| {
        while !all() {
            assert!(Instant::now() < deadline, "the transports did not end");
            thread::sleep(Duration::from_millis(1));
        }
    };
    waits(&|| {
        (gone.iter()).all(|generation| {
            let io = &runtime.peers[generation].io;
            io.client_left() && io.has_pending()
        })
    });
    socket.write_all(&[0xc0, 0]).unwrap();
    waits(&|| runtime.peers[&client].io.has_pending_incoming());
    socket
}

/// The connections whose end no pass has read.
fn unread(runtime: &Runtime<'_>) -> usize {
    let peers = runtime.peers.values();
    peers.filter(|peer| peer.io.has_pending_incoming()).count()
}

#[test]
fn a_crowd_that_ends_at_once_keeps_nobody_waiting() {
    with_runtime(128, |runtime, _| {
        let mut socket = crowd(runtime);
        assert_eq!(unread(runtime), GONE + 1);
        runtime.turn_at(Instant::now()).unwrap();
        assert_eq!(unread(runtime), GONE - SHARE);
        assert_eq!(
            read_frame(&mut socket).0,
            0xd0,
            "answered by the first pass"
        );
        // The next pass is at once while one of them waits.
        while runtime.visits.are_left() {
            assert!(
                runtime.pass_runnable(true, true).is_some(),
                "it would sleep"
            );
            runtime.turn_at(Instant::now()).unwrap();
        }
        assert_eq!(unread(runtime), 0);
        until(runtime, |r| r.peers.len() == 1);
    });
}

#[test]
fn a_stop_does_not_wait_for_the_shares() {
    with_runtime(128, |runtime, _| {
        let _socket = crowd(runtime);
        runtime.turn_at(Instant::now()).unwrap();
        assert!(runtime.visits.are_left());
        runtime.stopping = true;
        runtime.connections().unwrap();
        assert!(!runtime.visits.are_left());
    });
}
