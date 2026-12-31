//! A CONNECT takes a session over while packets of the old connection are
//! already framed and wait for the coordinator: a PUBACK and a normal
//! DISCONNECT the client sent before it connected again on a new socket.
//! Those packets precede the takeover; they are applied first, in their
//! order: the PUBACK retires its delivery, the DISCONNECT 0x00 cancels the
//! Will (MQTT-3.14.4-3). What the old connection's task frames after the
//! takeover is not read: its delivery is sent again with DUP, and the
//! connection's end is a loss, which publishes its Will.
//!
//! The runtime is the real one, with its SQLite writer; the old
//! connection's packets are framed by its real task while the test holds
//! the coordinator.
use super::peer_deadlines::{Uncapped, panic_of, set_planted};
use super::read_deferral_wait::SkipsEmptySweeps;
use super::read_record_gap::{Release, on_pool, stop_in_gap};
use super::*;
use crate::mono::Frozen;
use crate::net::reactor::Reactors;
use crate::runtime::peer_deadlines::Planted;

const CLIENT: &[u8] = b"framed-takeover";

struct World {
    old: ConnectionGeneration,
    old_client: TcpStream,
    will: OperationId,
    packet_id: [u8; 2],
}

/// W, with a Will and a session that never expires, subscribed to `t`;
/// a publisher sends m0 at QoS 1, which W reads and leaves unacknowledged.
fn world(runtime: &mut Runtime<'_>) -> World {
    let (old, mut old_client) = peer(runtime);
    runtime
        .connect(old, will_connect(CLIENT, SessionExpiry::Never))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut old_client).0, 0x20);
    let will = runtime.peers[&old].opened_by(runtime.origin()).unwrap();
    runtime
        .packet(old, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
        .unwrap();
    assert_eq!(served_frame(runtime, &mut old_client).0, 0x90);
    let (publisher, mut sender) = peer(runtime);
    runtime
        .connect(publisher, connect_packet(b"framed-publisher"))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut sender).0, 0x20);
    runtime.packet(publisher, 0x32, publish_body(1)).unwrap();
    let (header, body) = served_frame(runtime, &mut old_client);
    assert_eq!(header, 0x32, "m0, first sent");
    World {
        old,
        old_client,
        will,
        packet_id: [body[3], body[4]],
    }
}

/// Writes `bytes` on the old connection and waits, without serving the
/// runtime, until its task has framed `packets` packets for the
/// coordinator.
fn framed(runtime: &Runtime<'_>, world: &mut World, bytes: &[u8], packets: usize) {
    world.old_client.write_all(bytes).unwrap();
    let deadline = Instant::now() + PATIENCE;
    while runtime.peers[&world.old].io.framed_waiting() < packets {
        assert!(Instant::now() < deadline, "the packets were never framed");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The CONNECT of the same client on a new connection, processed by the
/// coordinator before anything else of the old one.
fn connect_again(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    client_again(runtime, CLIENT)
}

/// The same for the client `id`.
fn client_again(runtime: &mut Runtime<'_>, id: &[u8]) -> (ConnectionGeneration, TcpStream) {
    let (new, client) = peer(runtime);
    runtime
        .connect(new, will_connect(id, SessionExpiry::Never))
        .unwrap();
    (new, client)
}

/// The new connection's CONNACK, with its session, then the first frame
/// it reads once the runtime has nothing left to do, if one comes.
fn after_connack(
    runtime: &mut Runtime<'_>,
    world: &World,
    client: &mut TcpStream,
) -> Option<(u8, Vec<u8>)> {
    let (header, body) = served_frame(runtime, client);
    assert_eq!(header, 0x20);
    assert_eq!(body[0], 1, "session present");
    until(runtime, |r| {
        !r.peers.contains_key(&world.old)
            && !r.owner.session_status().lifecycle_pending
            && r.owner.will_dispatch().is_none()
            && r.inputs.is_empty()
            && r.closing_facts() == 0
    });
    client
        .set_read_timeout(Some(Duration::from_millis(2)))
        .unwrap();
    let deadline = Instant::now() + Duration::from_millis(300);
    let mut first = [0u8; 1];
    let frame = loop {
        match client.peek(&mut first) {
            Ok(0) => panic!("the new connection closed"),
            Ok(_) => {
                client.set_read_timeout(Some(PATIENCE)).unwrap();
                break Some(read_frame(client));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("peek failed: {err:?}"),
        }
        if Instant::now() >= deadline {
            break None;
        }
        pump(runtime);
    };
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    frame
}

/// The Will publications of `will` the store committed.
fn published(directory: &Path, will: OperationId) -> usize {
    let state =
        mqttiumd_store_volatile::LogStore::inspect(&directory.join("store.sqlite")).unwrap();
    state
        .operations
        .values()
        .filter(|row| {
            matches!(
                row.decision,
                mqttiumd_store_api::Decision::Committed(CommitFacts::WillPublished { will: w, .. })
                    if w == will
            )
        })
        .count()
}

fn redelivered(frame: Option<(u8, Vec<u8>)>) -> bool {
    frame.is_some_and(|(header, _)| header == 0x3a)
}

/// PUBACK then DISCONNECT 0x00, both framed before the takeover: m0 is
/// not sent again, and the Will the client cancelled is not published.
#[test]
fn a_puback_and_a_disconnect_framed_before_a_takeover_are_applied_first() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        let [high, low] = world.packet_id;
        framed(runtime, &mut world, &[0x40, 2, high, low, 0xe0, 0], 2);
        let (_, mut client) = connect_again(runtime);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(
            frame.is_none(),
            "a delivery its client acknowledged before the takeover is sent again: {frame:?}"
        );
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
    });
}

/// DISCONNECT 0x00 alone, framed before the takeover: m0, never
/// acknowledged, is sent again with DUP; no Will.
#[test]
fn a_disconnect_framed_before_a_takeover_cancels_the_will() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        framed(runtime, &mut world, &[0xe0, 0], 1);
        let (_, mut client) = connect_again(runtime);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(redelivered(frame.clone()), "{frame:?}");
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
    });
}

/// PUBACK and DISCONNECT sent after the takeover began: the old connection
/// is no longer read. m0 is sent again with DUP and the end of the old
/// connection is a loss: its Will is published once.
#[test]
fn packets_after_the_takeover_cutoff_are_not_applied() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        let (_, mut client) = connect_again(runtime);
        let [high, low] = world.packet_id;
        let _ = world.old_client.write_all(&[0x40, 2, high, low, 0xe0, 0]);
        let frame = after_connack(runtime, &world, &mut client);
        assert!(redelivered(frame.clone()), "{frame:?}");
        until(runtime, |_| published(directory, world.will) == 1);
    });
}

/// Fills the ordinary input lane with PINGREQs of an idle connection until
/// exactly one place remains.
fn leave_one_ordinary_place(runtime: &mut Runtime<'_>) {
    let (filler, mut client) = peer(runtime);
    runtime
        .connect(filler, connect_packet(b"framed-filler"))
        .unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20);
    let mut order = 100;
    while runtime.ordinary_room() > 1 {
        runtime
            .queue(Input::Packet {
                connection: filler,
                ingress_order: order,
                packet: InboundPacket::Pingreq,
            })
            .unwrap();
        order += 1;
    }
    assert_eq!(runtime.ordinary_room(), 1);
}

/// A DISCONNECT 0x00 with a Session Expiry Interval, framed before the
/// takeover while one ordinary input place remains. The DISCONNECT needs
/// no ordinary place: it is applied, its expiry override is kept for the
/// session's end, and the Will the client cancelled is not published.
#[test]
fn a_framed_disconnect_is_applied_before_a_takeover_with_one_ordinary_place() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        leave_one_ordinary_place(runtime);
        // DISCONNECT 0x00, Session Expiry Interval 100 s.
        framed(
            runtime,
            &mut world,
            &[0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 100],
            1,
        );
        let old = world.old;
        let (_, mut client) = connect_again(runtime);
        let override_kept = expiry_kept(runtime, old);
        let _ = after_connack(runtime, &world, &mut client);
        assert_eq!(
            published(directory, world.will),
            0,
            "a Will cancelled by a DISCONNECT read before the takeover is published"
        );
        assert!(
            override_kept,
            "the Session Expiry Interval of the DISCONNECT is lost"
        );
    });
}

/// The same DISCONNECT behind a PINGREQ, which finds no ordinary place: what
/// is not applied before the takeover is still judged, in its order.
#[test]
fn a_framed_disconnect_counts_behind_a_packet_that_finds_no_place() {
    with_runtime(128, |runtime, directory| {
        let mut world = world(runtime);
        leave_one_ordinary_place(runtime);
        framed(
            runtime,
            &mut world,
            &[0xc0, 0, 0xe0, 7, 0x00, 5, 0x11, 0, 0, 0, 100],
            2,
        );
        let old = world.old;
        let (_, mut client) = connect_again(runtime);
        let override_kept = expiry_kept(runtime, old);
        let _ = after_connack(runtime, &world, &mut client);
        assert_eq!(published(directory, world.will), 0, "its Will is published");
        assert!(override_kept, "its Session Expiry Interval is lost");
    });
}

/// Whether the close of `old` holds the Session Expiry Interval of 100 seconds
/// that its client's DISCONNECT gave.
fn expiry_kept(runtime: &Runtime<'_>, old: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&old)
        .and_then(|peer| peer.cold.as_deref())
        .is_some_and(|cold| {
            cold.closing().and_then(|facts| facts.expiry) == Some(SessionExpiry::After(100))
        })
        || runtime.closing_facts_iter().any(|input| {
            matches!(input,
                Input::EndSessionWill {
                    connection,
                    expiry: SessionExpiry::After(100),
                    publish: false,
                    ..
                } if connection.generation == old)
        })
}

/// A malformed fixed header framed before the takeover: the old
/// connection's refusal is recorded and answered as on the ordinary path
/// (DISCONNECT 0x81), not turned into a takeover close (0x8e).
#[test]
fn a_refusal_framed_before_a_takeover_keeps_its_cause_and_reason() {
    with_runtime(128, |runtime, _| {
        let mut world = world(runtime);
        // A non-canonical Remaining Length.
        framed(runtime, &mut world, &[0xc0, 0x80, 0], 1);
        let old = world.old;
        let (_, _client) = connect_again(runtime);
        let cause = runtime
            .peers
            .get(&old)
            .and_then(|peer| peer.closing())
            .map(|(code, _)| code);
        let (header, body) = served_frame(runtime, &mut world.old_client);
        assert_eq!(
            (header, body.first().copied()),
            (0xe0, Some(0x81)),
            "the refusal is answered with the reason of a takeover"
        );
        assert_eq!(cause, Some("malformed_header"));
    });
}

/// The one thread of `pool` is busy with another connection: what the client
/// of `old` sends stays in its socket until the guard is dropped.
fn busy(runtime: &mut Runtime<'_>, pool: &Reactors) -> (TcpStream, Release) {
    let (other, _) = peer(runtime);
    let mut client = on_pool(runtime, other, pool);
    let (stopped, release) = stop_in_gap(runtime, other);
    client.write_all(&[0xc0, 0]).unwrap();
    stopped.recv_timeout(PATIENCE).expect("the thread is busy");
    (client, release)
}

/// A client with a Will, served by the thread of `pool`.
fn on_the_pool(runtime: &mut Runtime<'_>, pool: &Reactors) -> World {
    client_on_the_pool(runtime, pool, CLIENT)
}

/// The same for the client `id`.
fn client_on_the_pool(runtime: &mut Runtime<'_>, pool: &Reactors, id: &[u8]) -> World {
    let (old, _) = peer(runtime);
    let mut old_client = on_pool(runtime, old, pool);
    runtime
        .connect(old, will_connect(id, SessionExpiry::Never))
        .unwrap();
    assert_eq!(served_frame(runtime, &mut old_client).0, 0x20);
    let will = runtime.peers[&old].opened_by(runtime.origin()).unwrap();
    World {
        old,
        old_client,
        will,
        packet_id: [0; 2],
    }
}

/// The client comes back, and `release` lets the thread of its old connection go
/// on within the time that it has: the clock stands still until that connection
/// is gone.
fn back_in_time(runtime: &mut Runtime<'_>, world: &World, release: Release) -> TcpStream {
    let _clock = Frozen::at(Instant::now());
    let (_, client) = connect_again(runtime);
    drop(release);
    until(runtime, |r| !r.peers.contains_key(&world.old));
    client
}

/// The client says DISCONNECT, closes, and comes back while the thread of its
/// old connection is busy: the DISCONNECT, in the socket, is read first.
#[test]
fn a_disconnect_not_read_yet_cancels_the_will_before_a_takeover() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, directory| {
        let mut world = on_the_pool(runtime, &pool);
        let (_other, release) = busy(runtime, &pool);
        world.old_client.write_all(&[0xe0, 0]).unwrap();
        world
            .old_client
            .shutdown(std::net::Shutdown::Write)
            .unwrap();
        let mut client = back_in_time(runtime, &world, release);
        assert_eq!(after_connack(runtime, &world, &mut client), None);
        assert_eq!(published(directory, world.will), 0, "it left in good order");
    });
}

/// The DISCONNECT is read, and not yet handed over.
#[test]
fn a_disconnect_on_its_way_from_the_transport_cancels_the_will_before_a_takeover() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, directory| {
        let mut world = on_the_pool(runtime, &pool);
        let (stopped, release) = stop_in_gap(runtime, world.old);
        world.old_client.write_all(&[0xe0, 0]).unwrap();
        stopped.recv_timeout(PATIENCE).expect("it is read");
        let mut client = back_in_time(runtime, &world, release);
        assert_eq!(after_connack(runtime, &world, &mut client), None);
        assert_eq!(published(directory, world.will), 0, "it left in good order");
    });
}

/// More packets than the lane holds come with the DISCONNECT. The transport
/// keeps it behind the lane, framed or not, and has read the whole socket. Its
/// thread is busy when the client comes back: nothing takes the places that the
/// lane gives back until then.
#[test]
fn a_disconnect_behind_a_full_lane_cancels_the_will_before_a_takeover() {
    for before in [net::INPUT_SLOTS, net::INPUT_SLOTS + 9] {
        let pool = Reactors::new(1).unwrap();
        with_runtime(128, |runtime, directory| {
            let mut world = on_the_pool(runtime, &pool);
            let mut sent = [0xc0, 0].repeat(before);
            sent.extend([0xe0, 0]);
            framed(runtime, &mut world, &sent, net::INPUT_SLOTS);
            let deadline = Instant::now() + PATIENCE;
            while !runtime.peers[&world.old].io.leaves_unread() {
                assert!(Instant::now() < deadline, "the transport did not stop");
                thread::sleep(Duration::from_millis(1));
            }
            let (_other, release) = busy(runtime, &pool);
            let mut client = back_in_time(runtime, &world, release);
            assert_eq!(after_connack(runtime, &world, &mut client), None);
            assert_eq!(published(directory, world.will), 0, "{before} before it");
        });
    }
}

/// What the old connection holds back does not hold the new one: the thread
/// that would read it stays busy, and the takeover goes on.
#[test]
fn a_takeover_does_not_wait_for_a_thread_that_stays_busy() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, directory| {
        let mut world = on_the_pool(runtime, &pool);
        let (_other, release) = busy(runtime, &pool);
        world.old_client.write_all(&[0xe0, 0]).unwrap();
        let (_, mut client) = connect_again(runtime);
        until(runtime, |r| {
            r.peers.get(&world.old).is_none_or(|peer| {
                peer.closing().is_some() || peer.retire_code() == Some("session_taken_over")
            })
        });
        drop(release);
        assert_eq!(after_connack(runtime, &world, &mut client), None);
        assert_eq!(published(directory, world.will), 1, "a loss");
    });
}

/// How long `served` waits for a signal before it takes it that none comes.
const NO_SIGNAL: Duration = Duration::from_millis(50);

/// Serves the runtime as the broker does, without the periodic pass of the
/// tests: a pass follows another while there is something to do, then a signal, or
/// the instant that the wait names. `clock` moves to that instant when no signal
/// comes, up to `last`. It fails if the coordinator turns, or sleeps on
/// `condition`.
fn served(
    runtime: &mut Runtime<'_>,
    clock: &Frozen,
    last: Instant,
    condition: impl Fn(&Runtime<'_>) -> bool,
) {
    let _uncapped = Uncapped::on();
    let _skips = SkipsEmptySweeps::on();
    let deadline = Instant::now() + PATIENCE;
    let mut waits_of_zero = 0;
    while !condition(runtime) {
        let now = clock.now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let Some(until) = (runtime.served_end(idle, true, now)).and_then(|end| end.wait_until())
        else {
            continue;
        };
        if until.is_some_and(|at| at <= now) {
            waits_of_zero += 1;
            assert!(
                waits_of_zero < 20,
                "the coordinator turns for {:?}",
                runtime.wait_sources(now, until.unwrap())
            );
            continue;
        }
        if !runtime.wake.wait_until(Some(Instant::now() + NO_SIGNAL)) {
            match until.filter(|at| *at <= last) {
                Some(at) => clock.advance(at - now),
                None => assert!(
                    Instant::now() < deadline,
                    "the coordinator sleeps: {}",
                    runtime.rest_report()
                ),
            }
        }
    }
}

/// Whether a takeover waits for what `old` has not read.
fn is_looked_at(runtime: &Runtime<'_>, old: ConnectionGeneration) -> bool {
    let cold = runtime.peers.get(&old).and_then(|old| old.cold.as_deref());
    cold.is_some_and(|cold| cold.takeover_look.is_some() && cold.closing().is_none())
}

/// Two clients come back, one 5 ms after the other, and the thread of their old
/// connections stays busy. While the takeovers wait, their CONNECTs have nothing
/// to do and the coordinator rests: only the end of each wait wakes it, at its
/// own instant.
#[test]
fn the_coordinator_rests_until_the_end_of_each_wait_before_a_takeover() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let mut first = client_on_the_pool(runtime, &pool, b"first");
        let mut second = client_on_the_pool(runtime, &pool, b"second");
        let (_other, release) = busy(runtime, &pool);
        for world in [&mut first, &mut second] {
            world.old_client.write_all(&[0xc0, 0]).unwrap();
        }
        let clock = Frozen::at(Instant::now());
        let begun = clock.now();
        let apart = Duration::from_millis(5);
        let (_, mut first_client) = client_again(runtime, b"first");
        assert!(is_looked_at(runtime, first.old));
        clock.advance(apart);
        let (_, mut second_client) = client_again(runtime, b"second");
        for (world, end) in [(&first, begun), (&second, begun + apart)] {
            let end = end + READ_DEFER_STEP;
            served(runtime, &clock, end, |r| !is_looked_at(r, world.old));
            assert_eq!(clock.now(), end, "not before the end of its wait");
        }
        drop(clock);
        drop(release);
        for (world, client) in [(&first, &mut first_client), (&second, &mut second_client)] {
            assert_eq!(after_connack(runtime, world, client), None);
        }
    });
}

/// The client had said DISCONNECT, or only sent a packet. Once its old connection
/// has read it, the transport wakes the coordinator, and the takeover goes on.
#[test]
fn a_takeover_goes_on_once_the_old_connection_has_read_all() {
    for sent in [[0xe0, 0], [0xc0, 0]] {
        let pool = Reactors::new(1).unwrap();
        with_runtime(128, |runtime, _| {
            let mut world = on_the_pool(runtime, &pool);
            let (_other, release) = busy(runtime, &pool);
            world.old_client.write_all(&sent).unwrap();
            if sent[0] == 0xe0 {
                world
                    .old_client
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap();
            }
            let clock = Frozen::at(Instant::now());
            let begun = clock.now();
            let (_, mut client) = connect_again(runtime);
            assert!(is_looked_at(runtime, world.old));
            drop(release);
            // The DISCONNECT ends the old connection, and the clock stands still.
            // Else the transport hands the packet over just before it says that
            // it no longer reads: seen in between, the end of the wait decides.
            let last = match sent[0] {
                0xe0 => begun,
                _ => begun + READ_DEFER_STEP,
            };
            served(runtime, &clock, last, |r| r.session_requests.is_empty());
            drop(clock);
            assert_eq!(after_connack(runtime, &world, &mut client), None);
        });
    }
}

/// The broker stops 1 ms before the end of the wait. The old connection still has
/// its time to read the DISCONNECT, and no more than that.
#[test]
fn a_stop_takes_nothing_of_the_wait_before_a_takeover() {
    for reads in [true, false] {
        let pool = Reactors::new(1).unwrap();
        with_runtime(128, |runtime, directory| {
            let mut world = on_the_pool(runtime, &pool);
            let (_other, release) = busy(runtime, &pool);
            world.old_client.write_all(&[0xe0, 0]).unwrap();
            world
                .old_client
                .shutdown(std::net::Shutdown::Write)
                .unwrap();
            let clock = Frozen::at(Instant::now());
            crate::gaps::look(clock.now());
            let pass = |runtime: &mut Runtime<'_>, after| {
                clock.advance(after);
                crate::gaps::look(clock.now());
                runtime.turn_at(clock.now()).unwrap();
            };
            let (_, mut client) = connect_again(runtime);
            assert!(is_looked_at(runtime, world.old));
            pass(runtime, READ_DEFER_STEP - Duration::from_millis(1));
            pass(runtime, Duration::from_secs(6));
            assert!(is_looked_at(runtime, world.old), "the stop decided");
            if reads {
                drop(release);
                until(runtime, |r| !r.peers.contains_key(&world.old));
                drop(clock);
                assert_eq!(after_connack(runtime, &world, &mut client), None);
                assert_eq!(published(directory, world.will), 0, "it left in good order");
                return;
            }
            for _ in 0..crate::gaps::GRACE.as_millis() / 100 {
                pass(runtime, Duration::from_millis(100));
            }
            assert!(!is_looked_at(runtime, world.old), "it waits for ever");
            drop(clock);
            drop(release);
        });
    }
}

/// With the end of the wait not armed, nothing wakes the coordinator for it: the
/// oracle of the deadlines says so at the first wait.
#[test]
fn a_takeover_whose_wait_has_no_end_is_seen() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let mut world = on_the_pool(runtime, &pool);
        let (_other, release) = busy(runtime, &pool);
        world.old_client.write_all(&[0xc0, 0]).unwrap();
        let clock = Frozen::at(Instant::now());
        let last = clock.now() + READ_DEFER_STEP;
        set_planted(Planted::NoTakeover);
        let (_, mut client) = connect_again(runtime);
        let seen = panic_of(|| served(runtime, &clock, last, |r| !is_looked_at(r, world.old)));
        set_planted(Planted::None);
        assert!(
            (seen.as_deref()).is_some_and(|seen| seen.contains("owes a deadline (Takeover)")),
            "{seen:?}"
        );
        // Armed, the same state goes on.
        let old = runtime.peers.get_mut(&world.old).unwrap();
        (runtime.peer_deadlines).arm(world.old, old, runtime.started, runtime.progress_at);
        served(runtime, &clock, last, |r| !is_looked_at(r, world.old));
        drop(clock);
        drop(release);
        assert_eq!(after_connack(runtime, &world, &mut client), None);
    });
}
