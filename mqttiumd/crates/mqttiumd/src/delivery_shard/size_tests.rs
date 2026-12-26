//! What the end of one connection visits in the tables of its delivery
//! shard, at two sizes of what the other connections hold. Counted in
//! rows (`note_end_visited`), never timed.
use super::fence_tests::{Harness, OUTGOING_BYTES, harness, harness_sized, reader};
use super::*;
use crate::runtime::END_VISITED;
use mqttiumd_contract::ids::{DeliveryId, EffectSeq, OperationSeq, PublicationId, PublicationSeq};
use std::net::{TcpListener, TcpStream};

const OTHERS: u64 = 1_000;
/// More than what the closing connection holds, less than the others do.
const OWN_ROWS: u64 = 5;

/// The rows the detach of one connection, then the retirement of its
/// session, visit among `others` frames and bindings of another one.
fn rows_visited(others: u64) -> [u64; 2] {
    let Harness {
        incarnation,
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
    } = harness(&format!("size-{others}"));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let source = LogicalOwnerId::new(1);
    let key = |session, generation| ConnectionKey {
        session: SessionId::new(session),
        generation: ConnectionGeneration::new(generation),
    };
    let (closing, staying) = (key(1, 10), key(2, 20));
    let lease = InlineClaimLease::new();
    commands
        .send(CoordToShard::Attach {
            session: closing.session,
            reader: reader(),
            revision: Revision::new(1),
            generation: closing.generation,
            receive_maximum: 8,
            maximum_packet_size: 1024,
            version: Version::V5,
            bridge: false,
            outgoing: socket.outgoing_handle(),
            dirty_seq: lease.mark_dirty(),
            lease,
            awaits_qos0: false,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    for n in 0..others {
        let frame = EffectId {
            epoch,
            owner: source,
            sequence: EffectSeq::new(1_000 + n),
        };
        worker.frames.insert(
            frame,
            ShardPendingFrame {
                connection: staying,
                kind: FrameKind::Publish,
                packet_kind: "PUBLISH",
                packet_id: 1,
                was_retained: false,
                before: FrameLink::NONE,
                live: None,
            },
        );
        worker.outgoing_bindings.insert(
            (
                staying,
                OutboundPacketId::new(u16::try_from(n + 1).unwrap()).unwrap(),
            ),
            PubackTarget {
                delivery: DeliveryId {
                    publication: PublicationId::new(
                        incarnation,
                        epoch,
                        source,
                        PublicationSeq::new(n + 1),
                    ),
                    index: 0,
                },
                claim: OperationId::new(incarnation, epoch, source, OperationSeq::new(n + 1)),
                frame,
            },
        );
    }
    let visits = || END_VISITED.with(std::cell::Cell::get);
    let before = visits();
    let last = worker.sessions[&closing.session].last_frame;
    worker.cleanup_generation_state(closing, last).unwrap();
    let detached = visits();
    commands
        .send(CoordToShard::Retire {
            session: closing.session,
        })
        .unwrap();
    worker.drain_coord_messages().unwrap();
    let retired = visits();
    let held = usize::try_from(others).unwrap();
    assert_eq!(worker.frames.len(), held);
    assert_eq!(worker.outgoing_bindings.len(), held);
    socket.close();
    drop(worker);
    std::fs::remove_file(&events).unwrap();
    [detached - before, retired - detached]
}

#[test]
fn a_connection_that_ends_visits_only_what_it_holds_in_its_shard() {
    let visited = [0, OTHERS].map(rows_visited);
    println!("rows of a shard visited by a detach and a retirement: {visited:?}");
    assert!(
        visited.iter().flatten().all(|rows| *rows <= OWN_ROWS),
        "a detach and a retirement visited {visited:?} rows among 0 and {OTHERS} frames and \
         bindings of another connection"
    );
}

/// Detaches of other connections that wait for their own last result.
const WAITING: u64 = 200;

/// The rows a shard's pass visits for the detach of one connection while
/// `waiting` other connections wait to be detached, each for a result of
/// its own that the shard has not stepped.
fn rows_of_a_detach(waiting: u64) -> u64 {
    let Harness {
        epoch,
        mut worker,
        commands,
        events,
        _lanes,
        ..
    } = harness_sized(
        &format!("detaches-{waiting}"),
        OUTGOING_BYTES,
        u32::try_from(waiting + 1).unwrap(),
        Limits::BOUNDED,
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let socket = net::spawn(listener.accept().unwrap().0).unwrap();
    let key = |n: u64| ConnectionKey {
        session: SessionId::new(n),
        generation: ConnectionGeneration::new(10_000 + n),
    };
    let detached: Vec<_> = (0..=waiting)
        .map(|_| Arc::new(AtomicBool::new(false)))
        .collect();
    for n in 1..=waiting + 1 {
        let lease = InlineClaimLease::new();
        commands
            .send(CoordToShard::Attach {
                session: key(n).session,
                reader: reader(),
                revision: Revision::new(1),
                generation: key(n).generation,
                receive_maximum: 8,
                maximum_packet_size: 1024,
                version: Version::V5,
                bridge: false,
                outgoing: socket.outgoing_handle(),
                dirty_seq: lease.mark_dirty(),
                lease,
                awaits_qos0: false,
            })
            .unwrap();
        worker.drain_coord_messages().unwrap();
    }
    let detach = |worker: &mut DeliveryShardWorker, n: u64| {
        commands
            .send(CoordToShard::Detach {
                connection: key(n),
                dirty_seq: 2,
                completed: Arc::clone(&detached[usize::try_from(n - 1).unwrap()]),
            })
            .unwrap();
        worker.drain_coord_messages().unwrap();
    };
    for n in 1..=waiting {
        worker.push_terminal_back(Input::FrameResult {
            effect: EffectId {
                epoch,
                owner: LogicalOwnerId::new(1),
                sequence: EffectSeq::new(100_000 + n),
            },
            connection: key(n),
            progress: FrameProgress::Failed,
        });
        detach(&mut worker, n);
    }
    let done = |n: usize| detached[n].load(Ordering::Acquire);
    let others = usize::try_from(waiting).unwrap();
    let before = END_VISITED.with(std::cell::Cell::get);
    detach(&mut worker, waiting + 1);
    let visited = END_VISITED.with(std::cell::Cell::get) - before;
    assert!(done(others), "nothing holds this detach");
    assert!(!(0..others).any(done), "the others wait for their results");
    // Each of the others is found again once its own result is stepped.
    worker.drain_inputs().unwrap();
    worker.drain_coord_messages().unwrap();
    assert!((0..others).all(done), "every detach finishes");
    socket.close();
    drop(worker);
    std::fs::remove_file(&events).unwrap();
    visited
}

#[test]
fn a_detach_visits_no_other_detach_that_waits() {
    let visited = [0, WAITING].map(rows_of_a_detach);
    println!("rows visited by a detach among 0 and {WAITING} that wait: {visited:?}");
    assert!(
        visited.iter().all(|rows| *rows <= OWN_ROWS),
        "a detach visited {visited:?} rows among 0 and {WAITING} others that wait"
    );
}
