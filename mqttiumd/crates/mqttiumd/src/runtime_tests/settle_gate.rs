//! A wait less than `SETTLE_GRID` after the last settle of the
//! connection-deadline head does not settle it again
//! (`PeerDeadlines::settle`), unless the connection of that head was
//! touched since: a packet of a quiet connection moves its Keep Alive a
//! whole period later, across many cells, and a wait that kept the old
//! head would end almost a Keep Alive early, at an instant where nothing
//! is due.
//!
//! Driven on the real runtime with the coordinator's clock frozen
//! (`mono::Frozen`). The connection reports no packet heard by its
//! transport (the test writes nothing on its socket), so that its Keep
//! Alive runs from the last packet the core took, on the frozen clock,
//! until a test records one (`Connection::heard_at`).
use super::*;
use crate::runtime::peer_deadlines::{
    BETWEEN_SETTLE_READS, PeerDeadline, SETTLE_GRID, deadline_of, same_cell,
};

/// The earliest deadline `generation` owes, from its fields.
fn owed(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Option<Instant> {
    let peer = &runtime.peers[&generation];
    PeerDeadline::ALL
        .into_iter()
        .filter_map(|kind| {
            deadline_of(
                peer,
                kind,
                runtime.started,
                runtime.credit_progress,
                &runtime.peer_deadlines.bounds,
            )
        })
        .min()
}

#[test]
fn a_keep_alive_moved_across_cells_since_the_last_settle_is_settled_before_the_wait() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, client) = peer(runtime);
        let socket = Some(client);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 60,
                    ..connect_packet(b"settle-gate")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert!(
            runtime.peers[&generation].io.last_heard().is_none(),
            "the transport heard a packet: the Keep Alive would run on the wall clock"
        );
        let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(60))
            + Duration::from_nanos(1);
        // A pass 60 ms before the Keep Alive settles the head at it.
        clock.advance(due - Duration::from_millis(60) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((due, PeerDeadline::KeepAlive)),
        );
        // 40 ms later, within the gate, the core takes a PINGREQ of the
        // connection: its Keep Alive moves a whole period later.
        clock.advance(Duration::from_millis(40));
        assert!(clock.now() < due);
        runtime.packet(generation, 0xC0, Vec::new()).unwrap();
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        let owed = owed(runtime, generation).expect("a Keep Alive owed");
        assert!(
            owed > due + SETTLE_GRID,
            "the PINGREQ did not move the Keep Alive"
        );
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(
                |(at, _)| at <= owed && (at == owed || same_cell(runtime.started, at, owed))
            ),
            "the wait ends {:?} from now, the connection owes nothing for {:?}",
            head.map(|(at, _)| at.saturating_duration_since(clock.now())),
            owed.saturating_duration_since(clock.now()),
        );
        drop(socket);
    });
}

/// A packet the transport heard and kept moves the Keep Alive without any
/// visit: an acknowledgement read without credit is parked in the I/O
/// task (`ConnCore::park_unpaid_ack`) and publishes nothing to the
/// coordinator, whose next pass, within the gate, visits no connection.
/// The wait after it does not end at the Keep Alive settled before.
#[test]
fn a_keep_alive_moved_by_a_packet_parked_in_its_transport_is_settled_before_the_wait() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, client) = peer(runtime);
        let socket = Some(client);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 60,
                    ..connect_packet(b"settle-parked")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert!(runtime.peers[&generation].io.last_heard().is_none());
        let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(60))
            + Duration::from_nanos(1);
        clock.advance(due - Duration::from_millis(60) - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((due, PeerDeadline::KeepAlive)),
        );
        // 40 ms later, within the gate, the transport hears an
        // acknowledgement it parks; an unrelated pass follows.
        clock.advance(Duration::from_millis(40));
        assert!(clock.now() < due);
        runtime.peers[&generation].io.heard_at(clock.now());
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        let owed = owed(runtime, generation).expect("a Keep Alive owed");
        assert!(
            owed > due + SETTLE_GRID,
            "the packet heard did not move the Keep Alive"
        );
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(
                |(at, _)| at <= owed && (at == owed || same_cell(runtime.started, at, owed))
            ),
            "the wait ends {:?} from now, the connection owes nothing for {:?}",
            head.map(|(at, _)| at.saturating_duration_since(clock.now())),
            owed.saturating_duration_since(clock.now()),
        );
        drop(socket);
    });
}

/// The settle records the transport's mark it computed the Keep Alive
/// from, not one read after: an acknowledgement parked in the transport
/// between the computation of the earliest deadline and the record of the
/// settle pairs the old deadline with a mark that no longer differs from
/// the transport's, and the next settle inside the grid would keep the
/// old deadline, a whole Keep Alive early.
#[test]
fn a_packet_heard_between_the_two_reads_of_a_settle_is_settled_by_the_next() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, client) = peer(runtime);
        let socket = Some(client);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 60,
                    ..connect_packet(b"settle-between")
                },
            )
            .unwrap();
        until(runtime, |r| {
            r.session_requests.is_empty() && r.frames.is_empty()
        });
        assert!(runtime.peers[&generation].io.last_heard().is_none());
        let due = runtime.peers[&generation].last_heard_or_packet(runtime.started)
            + Duration::from_millis(keep_alive_ms(60))
            + Duration::from_nanos(1);
        clock.advance(due - Duration::from_millis(60) - clock.now());
        // The pass 60 ms before the Keep Alive settles the head at it; the
        // transport hears an acknowledgement it parks between the two reads.
        let heard = clock.now();
        BETWEEN_SETTLE_READS.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |peers: &PeerTable| {
                peers[&generation].io.heard_at(heard);
            }));
        });
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        assert!(
            BETWEEN_SETTLE_READS.with(|seam| seam.borrow().is_none()),
            "no settle ran"
        );
        assert_eq!(
            runtime.peer_deadlines.head(),
            Some((due, PeerDeadline::KeepAlive)),
            "the head was computed before the packet was heard"
        );
        // 40 ms later, within the gate, an unrelated pass.
        clock.advance(Duration::from_millis(40));
        assert!(clock.now() < due);
        runtime.turn_at(clock.now()).unwrap();
        runtime.settle_wait(clock.now());
        let owed = owed(runtime, generation).expect("a Keep Alive owed");
        assert!(
            owed > due + SETTLE_GRID,
            "the packet heard did not move the Keep Alive"
        );
        let head = runtime.peer_deadlines.head();
        assert!(
            head.is_some_and(
                |(at, _)| at <= owed && (at == owed || same_cell(runtime.started, at, owed))
            ),
            "the wait ends {:?} from now, the connection owes nothing for {:?}",
            head.map(|(at, _)| at.saturating_duration_since(clock.now())),
            owed.saturating_duration_since(clock.now()),
        );
        drop(socket);
    });
}
