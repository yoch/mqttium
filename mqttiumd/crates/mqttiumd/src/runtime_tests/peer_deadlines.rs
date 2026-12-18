//! The deadlines of the connections, armed at the instants their checks
//! first hold, so that a coordinator waits for them without its tick.
//!
//! Each case is driven on the real runtime and its threaded writer, with
//! the coordinator's clock frozen where the instant matters
//! (`mono::Frozen`): a deadline is checked one nanosecond before and at
//! its instant, and the wait a pass ends with is read from `after_pass`.
use super::*;
use crate::runtime::peer_deadlines::Planted;

/// The connections of these cases are accepted at the product's instant:
/// the CONNECT deadline they meet is the product's own.
fn peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    super::accepted_peer(runtime)
}

/// The removal of the coordinator's tick, for this thread until dropped.
pub(super) struct Uncapped(bool);

impl Uncapped {
    pub(super) fn on() -> Self {
        Self(UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true)))
    }
}

impl Drop for Uncapped {
    fn drop(&mut self) {
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(self.0));
    }
}

/// The names of the connections' obligations the tick used to discover.
const PEER_OBLIGATIONS: [&str; 4] = [
    "keep_alive",
    "close_flush",
    "connect_deadline",
    "deferred_publish",
];

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some())
}

/// A QoS 1 PUBLISH of MQTT 5.0 with this packet identifier.
fn publication(id: u8) -> InboundPacket {
    let body = [&b"\0\x01t\0"[..], &[id, 0], b"payload"].concat();
    let Ok(Packet::Core(packet)) = codec::decode_for(codec::Version::V5, 0x32, &body, BOUNDS)
    else {
        panic!("QoS 1 PUBLISH")
    };
    packet
}

/// An established connection of MQTT 5.0 with this Keep Alive.
fn established(
    runtime: &mut Runtime<'_>,
    client: &[u8],
    keep_alive: u16,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut socket) = peer(runtime);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive,
                ..connect_packet(client)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut socket).0, 0x20, "CONNACK");
    (generation, socket)
}

/// Gives `generation` something its idle shrink releases (an empty
/// receive window), as an active visit after it lists it, and arms its
/// deadlines.
fn owe_idle_shrink(runtime: &mut Runtime<'_>, generation: ConnectionGeneration) {
    let peer = runtime.peers.get_mut(&generation).unwrap();
    peer.receiving_mut();
    peer.shrink_listed = true;
    runtime.pending_peers.insert(generation);
    runtime.settle_peer_deadlines(crate::mono::now());
}

/// Makes `generation` wait with a publication whose window is held by a
/// frame whose write is not reported, since `since`. `full`: the window
/// refuses it.
fn defer_on_the_wire(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    since: Instant,
    full: bool,
) {
    let peer = runtime.peers.get_mut(&generation).unwrap();
    if full {
        let window = peer.receiving_mut();
        for id in 1..=crate::receiving::MAXIMUM as u16 {
            window
                .publish_qos(id, u64::from(id), Qos::AtLeastOnce)
                .unwrap();
        }
    }
    peer.cold_mut().deferred_publish = Some(DeferredPublish {
        packet: publication(200),
        ingress_order: 1_000,
        since,
        wire: true,
    });
    runtime.pending_peers.insert(generation);
}

/// A publication that waits on the wire past its 500 ms deadline while
/// its window still refuses it is closed although the ordinary lane is
/// full: the retry that would queue it needs room, the deadline does not.
#[test]
fn a_waiting_publication_past_its_wire_deadline_is_closed_under_a_full_lane() {
    with_runtime(128, |runtime, _| {
        let (generation, _socket) = established(runtime, b"wire-full-lane", 0);
        let since = crate::mono::now() - Duration::from_millis(600);
        defer_on_the_wire(runtime, generation, since, true);
        fill_ordinary_inputs(runtime, generation);
        assert_eq!(runtime.ordinary_room(), 0, "the ordinary lane is full");
        for _ in 0..2 {
            runtime.connections().unwrap();
        }
        let closed = ended(runtime, generation);
        runtime.inputs.clear();
        assert!(
            closed,
            "a publication 600 ms past its wire deadline keeps its connection open behind a full lane"
        );
    });
}

/// A connection that never sends its CONNECT is closed for its CONNECT
/// deadline: not at three seconds, one nanosecond after.
#[test]
fn a_connection_that_sends_no_connect_is_closed_at_its_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        for _ in 0..3 {
            runtime.turn_at(clock.now()).unwrap();
        }
        clock.advance(created + CONNECT_DEADLINE - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed at three seconds");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a connection silent past its CONNECT deadline is still open"
        );
    });
}

/// Without the tick, the wait after a pass that leaves a connection not
/// yet established ends at its CONNECT deadline: no tick bounds it.
#[test]
fn without_the_tick_a_connection_not_established_bounds_the_wait_by_its_deadline() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        runtime.turn_at(clock.now()).unwrap();
        let now = clock.now();
        let obligations = runtime.tick_obligations(now);
        assert!(
            obligations
                .iter()
                .all(|(name, _)| !PEER_OBLIGATIONS.contains(name)),
            "a connection's deadline still needs the tick: {obligations:?}"
        );
        let until = runtime.after_pass(true, true, now).wait_until();
        let deadline = created + CONNECT_DEADLINE + Duration::from_nanos(1);
        assert!(
            matches!(until, Some(Some(until)) if until <= deadline),
            "the wait ends at {until:?}, after the CONNECT deadline"
        );
    });
}

/// Keep Alive runs from the CONNECT, before the session open commits: a
/// connection with a Keep Alive of one second whose open is held is
/// closed one and a half seconds after its CONNECT, and not earlier.
#[test]
fn keep_alive_closes_a_connection_whose_open_is_held() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"held-open")
                },
            )
            .unwrap();
        let connected_at = clock.now();
        assert!(runtime.peers[&generation].pending, "the open is held");
        clock.advance(Duration::from_millis(1500));
        runtime.connections_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed at 1.5 s");
        assert!(runtime.peers[&generation].pending, "the open is still held");
        clock.advance(Duration::from_nanos(1));
        runtime.connections_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a silent connection {:?} after its CONNECT is still open",
            clock.now() - connected_at
        );
    });
}

/// The CONNECT deadline holds until the CONNACK enters the connection's
/// output queue, after the session open committed: a connection whose
/// output queue is full when its open commits is closed one nanosecond
/// after three seconds.
#[test]
fn a_blocked_connack_keeps_the_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        let peer = &runtime.peers[&generation];
        peer.io.hold_output(true);
        let mut filler = 0;
        while peer
            .io
            .try_send_outgoing(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from(vec![0xd0, 0]),
                payload: None,
                report: net::WriteReport::None,
            })
            .is_ok()
        {
            filler += 1;
        }
        assert!(filler > 0, "the output queue took nothing");
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 0,
                    ..connect_packet(b"blocked-connack")
                },
            )
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !runtime.session_requests.is_empty() {
            assert!(Instant::now() < deadline, "the open did not commit");
            runtime.turn_at(clock.now()).unwrap();
            thread::sleep(Duration::from_millis(1));
        }
        for _ in 0..3 {
            runtime.turn_at(clock.now()).unwrap();
        }
        assert!(
            runtime.peers[&generation].pending,
            "the CONNACK found room in a full output queue"
        );
        clock.advance(created + CONNECT_DEADLINE - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed at three seconds");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        runtime
            .peers
            .get(&generation)
            .inspect(|p| p.io.hold_output(false));
        assert!(
            ended(runtime, generation),
            "a connection whose CONNACK is blocked is open past its CONNECT deadline"
        );
    });
}

/// Two obligations due at once, one blocked on a full lane: the Keep
/// Alive of one connection closes it while the other's waiting
/// publication, which its window would now take, waits for room. The
/// blocked one neither hides the other nor makes the coordinator wait
/// zero: its wire progress deadline fired once and is no longer held, and
/// the wait after the passes ends later than now. Once room returns, the
/// publication is taken.
#[test]
fn a_due_obligation_blocked_on_a_full_lane_neither_hides_another_nor_spins() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        blocked_on_a_full_lane(runtime);
    });
}

/// The case of `a_due_obligation_blocked_on_a_full_lane_neither_hides_another_nor_spins`.
fn blocked_on_a_full_lane(runtime: &mut Runtime<'_>) {
    let (silent, _silent_socket) = established(runtime, b"due-silent", 1);
    let (waiting, _waiting_socket) = established(runtime, b"due-waiting", 0);
    let clock = crate::mono::Frozen::at(Instant::now());
    defer_on_the_wire(runtime, waiting, clock.now(), false);
    clock.advance(Duration::from_millis(1600));
    fill_ordinary_inputs(runtime, waiting);
    let queued = runtime.inputs.len();
    for _ in 0..3 {
        runtime.connections_at(clock.now()).unwrap();
    }
    let now = clock.now();
    let held = entries_of(runtime, waiting);
    // The connections' part of the wait: the passes above visit the
    // connections only, so a sweep or a scan may be due by now.
    let wait = runtime.peer_deadlines.earliest();
    let closed = ended(runtime, silent);
    let parked = runtime.peers[&waiting].deferred_publish().is_some();
    let obligations = runtime.tick_obligations(now);
    // Room returns: the publication is taken.
    assert!(queued > 0);
    runtime.inputs.clear();
    assert!(closed, "the silent connection is open");
    assert!(
        !ended(runtime, waiting),
        "the waiting publication's window takes it: no reason to close"
    );
    assert!(parked, "the publication was queued into a full lane");
    assert!(
        held.iter()
            .all(|(kind, _)| *kind != PeerDeadline::DeferredWire),
        "the wire progress deadline that fired is held again: {held:?}"
    );
    assert!(
        wait.is_none_or(|until| until > now),
        "the wait after the passes ends {:?} before now",
        wait.map(|until| now.saturating_duration_since(until))
    );
    assert!(
        obligations
            .iter()
            .all(|(name, _)| !PEER_OBLIGATIONS.contains(name)),
        "a connection's deadline still needs the tick: {obligations:?}"
    );
    runtime.connections_at(clock.now()).unwrap();
    assert!(
        runtime
            .peers
            .get(&waiting)
            .is_some_and(|peer| peer.deferred_publish().is_none()),
        "the publication still waits once room returned"
    );
    runtime.inputs.clear();
}

/// The witness above rejects a wire progress deadline that fires again at
/// every pass: with its firing left unrecorded, the entry is held again
/// past.
#[test]
fn the_full_lane_witness_rejects_a_wire_deadline_that_fires_again() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        set_planted(Planted::WireRefires);
        let message = panic_of(|| blocked_on_a_full_lane(runtime));
        set_planted(Planted::None);
        runtime.inputs.clear();
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("is held again")),
            "a wire deadline firing at every pass passed the witness: {message:?}"
        );
    });
}

/// A waiting publication whose window still refuses it, behind retained
/// output while the ordinary lane has room: output backpressure skips the
/// retry, and the wire progress deadline alone closes the connection,
/// not at 500 ms, one nanosecond after.
#[test]
fn retained_output_does_not_postpone_the_wire_deadline() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = established(runtime, b"wire-retained", 0);
        // The output lane of the client has no room: a full substitute.
        let (full, _queued) = std::sync::mpsc::sync_channel(net::OUTPUT_SLOTS);
        for _ in 0..net::OUTPUT_SLOTS {
            full.try_send(net::Write {
                expiry: None,
                correlation: None,
                bytes: net::FrameBytes::from_slice(&[0xd0, 0]),
                payload: None,
                report: net::WriteReport::Complete,
            })
            .unwrap();
        }
        let original = std::mem::replace(
            &mut runtime.peers.get_mut(&generation).unwrap().io.outgoing,
            full.into(),
        );
        runtime
            .packet(generation, 0x82, vec![0, 1, 0, 0, 1, b't', 1])
            .unwrap();
        until(runtime, |r| {
            r.inputs.is_empty() && r.peers[&generation].blocked_output().is_some()
        });
        let since = clock.now();
        defer_on_the_wire(runtime, generation, since, true);
        runtime.connections_at(since).unwrap();
        assert!(runtime.ordinary_room() > 0, "the ordinary lane is full");
        assert!(
            entries_of(runtime, generation).contains(&(
                PeerDeadline::DeferredWire,
                since + Duration::from_millis(500) + Duration::from_nanos(1)
            )),
            "the wire progress deadline is not held at 500 ms: {:?}",
            entries_of(runtime, generation)
        );
        clock.advance(Duration::from_millis(500));
        runtime.connections_at(clock.now()).unwrap();
        let survived = !ended(runtime, generation);
        let retained = runtime.peers[&generation].blocked_output().is_some();
        clock.advance(Duration::from_nanos(1));
        runtime.connections_at(clock.now()).unwrap();
        let closed = ended(runtime, generation);
        if let Some(peer) = runtime.peers.get_mut(&generation) {
            peer.io.outgoing = original;
        }
        assert!(survived, "closed at 500 ms");
        assert!(retained, "the output is no longer retained");
        assert!(
            closed,
            "a publication past its wire deadline keeps its connection open behind retained output"
        );
    });
}

/// The coordinator of the delivery shards (K > 0) keeps its tick when the
/// tests remove it: its waits have not been audited without it.
#[test]
fn a_coordinator_with_delivery_shards_keeps_its_tick() {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(1).unwrap()),
        Hooks::default(),
        |runtime, _| {
            let _uncapped = Uncapped::on();
            let deadline = Instant::now() + PATIENCE;
            loop {
                assert!(Instant::now() < deadline, "the coordinator never waits");
                let before = runtime.progress;
                let now = Instant::now();
                runtime.turn_at(now).unwrap();
                match runtime
                    .after_pass(runtime.progress == before, true, now)
                    .wait_until()
                {
                    None => thread::sleep(Duration::from_millis(1)),
                    Some(until) => {
                        assert!(
                            until.is_some_and(|until| until <= now + IDLE_TICK),
                            "a K > 0 wait is not bounded by the tick: {until:?}"
                        );
                        break;
                    }
                }
            }
        },
    );
}

/// Without the tick, a genuinely idle coordinator, one established client
/// with no Keep Alive whose queues are shrunk, waits for a signal only;
/// the single-owner loop then blocks without a bound, and a parked write
/// completion as the only obligation keeps its 1 ms bound.
#[test]
fn without_the_tick_an_idle_coordinator_waits_for_a_signal_only() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(true));
        let (generation, _socket) = established(runtime, b"idle-signal", 0);
        let clock = crate::mono::Frozen::at(Instant::now());
        let deadline = Instant::now() + PATIENCE;
        let mut end;
        loop {
            clock.advance(Duration::from_millis(250));
            let before = runtime.progress;
            runtime.turn_at(clock.now()).unwrap();
            end = runtime.after_pass(runtime.progress == before, true, clock.now());
            if end.wait_until() == Some(None) || Instant::now() >= deadline {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(runtime.peers.contains_key(&generation), "the client stays");
        assert_eq!(
            end.wait_until(),
            Some(None),
            "an idle coordinator waits with a bound: {end:?}, obligations {:?}",
            runtime.tick_obligations(clock.now())
        );
        assert_eq!(
            super::super::start::owner_wait(runtime, false, false),
            None,
            "the single-owner poll of an idle coordinator is bounded"
        );
        let before = Instant::now();
        let deferred = super::super::start::owner_wait(runtime, false, true);
        assert!(
            deferred.is_some_and(|until| until >= before + Duration::from_millis(1)
                && until <= Instant::now() + Duration::from_millis(1)),
            "a parked write completion lost its bound: {deferred:?}"
        );
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(false));
    });
}

/// The entries of the index for one connection, by kind.
fn entries_of(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
) -> Vec<(PeerDeadline, Instant)> {
    let mut entries: Vec<_> = runtime
        .peer_deadlines
        .entries()
        .filter(|(_, g, _)| *g == generation)
        .map(|(at, _, kind)| (kind, at))
        .collect();
    entries.sort();
    entries
}

/// Each deadline is held at the instant its check first holds: the
/// strict ones one nanosecond after their span.
#[test]
fn the_index_holds_each_deadline_at_its_instant() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        let ns = Duration::from_nanos(1);
        assert_eq!(
            entries_of(runtime, generation),
            [(PeerDeadline::Connect, created + CONNECT_DEADLINE + ns)]
        );
        clock.advance(Duration::from_millis(10));
        runtime
            .connect(
                generation,
                codec::Connect {
                    keep_alive: 1,
                    ..connect_packet(b"instants")
                },
            )
            .unwrap();
        assert_eq!(
            entries_of(runtime, generation),
            [
                (PeerDeadline::Connect, created + CONNECT_DEADLINE + ns),
                (
                    PeerDeadline::KeepAlive,
                    clock.now() + Duration::from_millis(1500) + ns
                ),
            ]
        );
        runtime.turn_at(clock.now()).unwrap();
        let until = runtime.after_pass(true, true, clock.now()).wait_until();
        assert!(
            matches!(until, Some(Some(until)) if until <= clock.now() + Duration::from_millis(1500) + ns),
            "{until:?}"
        );
    });
}

/// Packets heard move a Keep Alive deadline later without any operation
/// on the index: the entry slides when it is popped.
#[test]
fn packets_heard_push_nothing_onto_the_index() {
    with_runtime(128, |runtime, _| {
        let (generation, mut socket) = established(runtime, b"slide", 1);
        for _ in 0..3 {
            pump(runtime);
        }
        let pushes = runtime.peer_deadlines.pushes;
        let len = runtime.peer_deadlines.len();
        for _ in 0..20 {
            socket.write_all(&[0xc0, 0]).unwrap();
            let ingress = runtime.peers[&generation].ingress;
            until(runtime, |r| r.peers[&generation].ingress > ingress);
            pump(runtime);
            assert_eq!(read_frame(&mut socket).0, 0xd0, "PINGRESP");
        }
        // The visits of an active connection list it for shrinking once.
        assert!(
            runtime.peer_deadlines.pushes <= pushes + 1,
            "{} pushes for 20 packets",
            runtime.peer_deadlines.pushes - pushes
        );
        assert!(runtime.peer_deadlines.len() <= len + 1);
        assert_eq!(
            entries_of(runtime, generation)
                .iter()
                .filter(|(kind, _)| *kind == PeerDeadline::KeepAlive)
                .count(),
            1
        );
    });
}

/// Runs `check` and returns the message it panicked with, if any.
fn panic_of(check: impl FnOnce()) -> Option<String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(check))
        .err()
        .map(|payload| {
            payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default()
        })
}

/// The oracle of the index rejects a finite deadline the index misses:
/// with the CONNECT deadline never armed, the wait after a pass fails.
#[test]
fn the_oracle_rejects_a_missing_finite_deadline() {
    with_runtime(128, |runtime, _| {
        let planted = &crate::runtime::peer_deadlines::PLANTED;
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::NoConnect));
        let (_generation, _socket) = peer(runtime);
        let now = crate::mono::now();
        runtime.turn_at(now).unwrap();
        let message = panic_of(|| {
            runtime.after_pass(true, true, now);
        });
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::None));
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("owes a deadline")),
            "the missing CONNECT deadline passed the oracle: {message:?}"
        );
        // Armed, the same state passes.
        runtime.turn_at(now).unwrap();
        runtime.after_pass(true, true, now);
    });
}

/// The oracle rejects a zero wait in a genuinely idle broker: entries no
/// longer owed kept unrevalidated would make the wait after the pass
/// zero, with no connection due.
#[test]
fn the_oracle_rejects_a_zero_wait_with_nothing_due() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        // Established by hand: the CONNECT deadline is no longer owed.
        let peer = runtime.peers.get_mut(&generation).unwrap();
        peer.connected = true;
        let planted = &crate::runtime::peer_deadlines::PLANTED;
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::NoRevalidation));
        clock.advance(created + CONNECT_DEADLINE + Duration::from_millis(1) - clock.now());
        let now = clock.now();
        runtime.turn_at(now).unwrap();
        let message = panic_of(|| {
            runtime.after_pass(true, true, now);
        });
        planted.with(|p| p.set(crate::runtime::peer_deadlines::Planted::None));
        assert!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("would wait zero")),
            "a dead entry past passed the oracle: {message:?}"
        );
        // Revalidated, the entry is dropped and the same state passes.
        runtime.turn_at(now).unwrap();
        runtime.after_pass(true, true, now);
        assert!(runtime.peer_deadlines.earliest().is_none_or(|at| at > now));
    });
}

/// Plants `planted` in the index of this thread.
fn set_planted(planted: Planted) {
    crate::runtime::peer_deadlines::PLANTED.with(|p| p.set(planted));
}

/// The oracle at `now`: the message it rejects the index with, if any.
fn oracle_at(runtime: &Runtime<'_>, now: Instant) -> Option<String> {
    panic_of(|| runtime.check_peer_deadlines(now))
}

/// The oracle compares by kind, past deadlines included: a Keep Alive
/// never armed is rejected behind an earlier entry of another kind (the
/// idle shrink), and once past.
#[test]
fn the_oracle_rejects_a_missing_keep_alive_masked_or_past() {
    with_runtime(128, |runtime, _| {
        set_planted(Planted::NoKeepAlive);
        let (generation, _socket) = established(runtime, b"no-keep-alive", 1);
        owe_idle_shrink(runtime, generation);
        set_planted(Planted::None);
        let now = crate::mono::now();
        let held = entries_of(runtime, generation);
        assert!(
            held.iter()
                .any(|(kind, _)| *kind == PeerDeadline::IdleShrink)
                && held
                    .iter()
                    .all(|(kind, _)| *kind != PeerDeadline::KeepAlive),
            "{held:?}"
        );
        let passed: Vec<_> = [
            ("behind the idle shrink", now),
            ("past", now + Duration::from_millis(1600)),
        ]
        .into_iter()
        .filter(|(_, at)| {
            oracle_at(runtime, *at).is_none_or(|m| !m.contains("owes a deadline (KeepAlive)"))
        })
        .map(|(case, _)| case)
        .collect();
        assert!(
            passed.is_empty(),
            "a Keep Alive missing passed the oracle: {passed:?}"
        );
        // Armed, the same connection passes.
        runtime.pending_peers.insert(generation);
        runtime.settle_peer_deadlines(now);
        assert_eq!(oracle_at(runtime, now), None);
    });
}

/// The one-shot deadlines are observed apart from the flags the index
/// keeps: a TLS grace entered, or a publication waiting on the wire,
/// recorded as fired but never held, is rejected.
#[test]
fn the_oracle_rejects_a_one_shot_deadline_recorded_as_fired_unheld() {
    with_runtime(128, |runtime, _| {
        let (grace, _grace_socket) = established(runtime, b"grace-unheld", 0);
        let (wire, _wire_socket) = established(runtime, b"wire-unheld", 0);
        let now = crate::mono::now();
        let peer = runtime.peers.get_mut(&grace).unwrap();
        peer.decide_close_for_test("normal_disconnect", now);
        let cold = peer.cold_mut();
        cold.tls_grace = true;
        cold.grace_entered = true;
        runtime.pending_peers.insert(grace);
        defer_on_the_wire(runtime, wire, now, true);
        set_planted(Planted::OneShotForgotten);
        runtime.settle_peer_deadlines(now);
        set_planted(Planted::None);
        let mut passed = Vec::new();
        for (generation, kind) in [(grace, "TlsGrace"), (wire, "DeferredWire")] {
            let message = oracle_at(runtime, now);
            if message.is_none_or(|m| {
                !m.contains(&format!(
                    "connection {} owes a deadline ({kind})",
                    generation.get()
                ))
            }) {
                passed.push(kind);
            }
            // Held, the connection passes.
            let peer = runtime.peers.get_mut(&generation).unwrap();
            peer.cold_mut().tls_grace = kind == "TlsGrace";
            peer.cold_mut().wire_fired = None;
            runtime.pending_peers.insert(generation);
            runtime.settle_peer_deadlines(now);
        }
        assert!(
            passed.is_empty(),
            "a one-shot deadline recorded as fired passed the oracle: {passed:?}"
        );
        assert_eq!(oracle_at(runtime, now), None);
        for generation in [grace, wire] {
            runtime.close(generation, "test_end").unwrap();
        }
    });
}

/// Of two TLS connections that close with their terminal write reported,
/// only the one whose earlier frame fact still waits enters the terminal
/// grace: it alone holds a grace deadline, 300 ms after its close began,
/// and is closed then; the other is closed at once.
#[test]
fn only_a_tls_close_that_entered_its_grace_waits_300_ms() {
    with_runtime(128, |runtime, directory| {
        let mut opened = Vec::new();
        for (n, client) in [&b"tls-plain-close"[..], b"tls-grace-close"]
            .into_iter()
            .enumerate()
        {
            let fixtures = directory.join(format!("tls-{n}"));
            std::fs::create_dir_all(&fixtures).unwrap();
            let (generation, mut tls) = tls_test_peer(runtime, &fixtures);
            let mut connect = connect_packet(client);
            connect.expiry = SessionExpiry::OnDisconnect;
            // No Keep Alive: the clients are silent from their CONNECT to
            // their DISCONNECT, through the TLS fixtures' generation and
            // durable commits, which a loaded machine stretches past 15 s.
            connect.keep_alive = 0;
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut tls).0, 0x20);
            until(runtime, |r| !r.peers[&generation].io.has_pending_written());
            opened.push((generation, tls));
        }
        let [(plain, mut plain_tls), (grace, mut grace_tls)]: [_; 2] =
            opened.try_into().ok().unwrap();
        let disconnect =
            |runtime: &mut Runtime<'_>,
             generation: ConnectionGeneration,
             tls: &mut rustls::StreamOwned<rustls::ClientConnection, TcpStream>| {
                runtime
                    .packet(generation, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 7])
                    .unwrap();
                assert_eq!(read_frame(tls), (0xe0, vec![0x82, 0]));
                let (_, since) = runtime.peers[&generation].closing().expect("closing");
                let deadline = Instant::now() + PATIENCE;
                while !runtime.peers[&generation].io.has_pending_written() {
                    assert!(Instant::now() < deadline, "the 0xe0 completion");
                    thread::sleep(Duration::from_millis(1));
                }
                since
            };

        // No frame fact waits: closed on the pass, no grace.
        let since = disconnect(runtime, plain, &mut plain_tls);
        runtime.connections_at(since).unwrap();
        assert!(ended(runtime, plain), "the plain TLS close waits");
        assert!(
            entries_of(runtime, plain)
                .iter()
                .all(|(kind, _)| *kind != PeerDeadline::TlsGrace),
            "a close that entered no grace holds a grace deadline"
        );

        // A PUBACK fact held by a pass budget of zero terminal facts.
        let pass_facts = runtime.limits.pass_facts;
        runtime.limits.pass_facts = 0;
        runtime.packet(grace, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.terminal_inputs.iter().any(|input| {
                matches!(input, Input::FrameResult { connection, .. }
                    if connection.generation == grace)
            })
        });
        assert_eq!(read_frame(&mut grace_tls).0, 0x40, "PUBACK");
        let since = disconnect(runtime, grace, &mut grace_tls);
        runtime.connections_at(since).unwrap();
        assert!(!ended(runtime, grace), "closed without its grace");
        runtime.settle_peer_deadlines(since);
        assert!(
            entries_of(runtime, grace)
                .contains(&(PeerDeadline::TlsGrace, since + Duration::from_millis(300))),
            "the grace deadline is not held at 300 ms: {:?}",
            entries_of(runtime, grace)
        );
        runtime
            .connections_at(since + Duration::from_millis(300) - Duration::from_nanos(1))
            .unwrap();
        assert!(!ended(runtime, grace), "closed before its grace ended");
        runtime
            .connections_at(since + Duration::from_millis(300))
            .unwrap();
        runtime.limits.pass_facts = pass_facts;
        assert!(ended(runtime, grace), "open after its grace");
        until(runtime, |r| {
            !r.peers.contains_key(&grace) && !r.peers.contains_key(&plain)
        });
    });
}

/// A connection whose credit wait the visit of another clears, the
/// waiting packet applied by that other connection's input terminal, is
/// then visited with no work left: its queues, idle again, owe their
/// shrink, and the index holds it.
#[test]
fn a_credit_wait_cleared_by_another_visit_keeps_the_idle_shrink() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (first, first_socket) = established(runtime, b"clears-first", 0);
        let (waiter, _waiter_socket) = established(runtime, b"clears-waiter", 0);
        assert!(first < waiter, "the visits run in generation order");
        owe_idle_shrink(runtime, waiter);
        // The waiter waits for a credit; its idle shrink entry lapses.
        let peer = runtime.peers.get_mut(&waiter).unwrap();
        assert!(peer.shrink_listed, "the waiter was never active");
        peer.cold_mut().capacity_wait = Some(clock.now());
        runtime.capacity_waiters += 1;
        runtime.pending_peers.insert(waiter);
        clock.advance(Duration::from_millis(250));
        runtime.connections_at(clock.now()).unwrap();
        runtime.settle_peer_deadlines(clock.now());
        let held = entries_of(runtime, waiter);
        assert!(
            held.iter()
                .all(|(kind, _)| *kind != PeerDeadline::IdleShrink)
                && held
                    .iter()
                    .any(|(kind, _)| *kind == PeerDeadline::CapacityWait),
            "{held:?}"
        );
        // The waiting packet, applied when the first connection's input
        // ends.
        let body = b"\0\x01t\0payload";
        let Ok(Packet::Core(packet)) = codec::decode_for(codec::Version::V5, 0x30, body, BOUNDS)
        else {
            panic!("QoS 0 PUBLISH")
        };
        runtime
            .queue(Input::Packet {
                connection: waiter,
                ingress_order: 1_000,
                packet,
            })
            .unwrap();
        drop(first_socket);
        let deadline = Instant::now() + PATIENCE;
        while !runtime.peers[&first].io.has_pending_incoming() {
            assert!(Instant::now() < deadline, "the end of the first input");
            thread::sleep(Duration::from_millis(1));
        }
        runtime.peer_cursor = 0;
        runtime.connections_at(clock.now()).unwrap();
        assert!(ended(runtime, first), "the first connection's input ended");
        assert!(
            runtime.peers[&waiter].cold.is_none(),
            "the credit wait was not cleared"
        );
        runtime.settle_peer_deadlines(clock.now());
        let held = entries_of(runtime, waiter);
        assert!(
            held.iter()
                .any(|(kind, _)| *kind == PeerDeadline::IdleShrink),
            "the idle shrink of a connection whose credit wait was cleared is not held: {held:?}"
        );
        assert_eq!(oracle_at(runtime, clock.now()), None);
    });
}

/// A TLS close whose terminal write is held while an earlier frame fact
/// waits enters no grace: at 300 ms it is still flushing, with no grace
/// deadline, and its close flush deadline holds. A close timestamp
/// replaced moves that deadline: the entry armed for the first slides to
/// the replacement, which closes the connection one nanosecond after two
/// seconds.
#[test]
fn a_tls_close_whose_terminal_write_is_held_flushes_without_grace() {
    with_runtime(128, |runtime, directory| {
        let fixtures = directory.join("tls-held");
        std::fs::create_dir_all(&fixtures).unwrap();
        let (generation, mut tls) = tls_test_peer(runtime, &fixtures);
        let mut connect = connect_packet(b"tls-held-close");
        connect.expiry = SessionExpiry::OnDisconnect;
        runtime.connect(generation, connect).unwrap();
        until(runtime, |r| r.session_requests.is_empty());
        assert_eq!(read_frame(&mut tls).0, 0x20);
        until(runtime, |r| !r.peers[&generation].io.has_pending_written());

        // A PUBACK fact held by a pass budget of zero terminal facts.
        let pass_facts = runtime.limits.pass_facts;
        runtime.limits.pass_facts = 0;
        runtime.packet(generation, 0x32, publish_body(1)).unwrap();
        until(runtime, |r| {
            r.terminal_inputs.iter().any(|input| {
                matches!(input, Input::FrameResult { connection, .. }
                    if connection.generation == generation)
            })
        });
        assert_eq!(read_frame(&mut tls).0, 0x40, "PUBACK");
        // The terminal DISCONNECT is held in the output queue.
        runtime.peers[&generation].io.hold_output(true);
        runtime
            .packet(generation, 0xe0, vec![0x00, 5, 0x11, 0, 0, 0, 7])
            .unwrap();
        let (_, since) = runtime.peers[&generation].closing().expect("closing");
        let ns = Duration::from_nanos(1);
        let grace = since + Duration::from_millis(300);
        for now in [since, grace] {
            runtime.connections_at(now).unwrap();
            runtime.settle_peer_deadlines(now);
            let held = entries_of(runtime, generation);
            assert!(!ended(runtime, generation), "closed at {:?}", now - since);
            assert!(
                held.iter().all(|(kind, _)| *kind != PeerDeadline::TlsGrace),
                "a close whose terminal write is held holds a grace deadline: {held:?}"
            );
            assert!(
                held.contains(&(PeerDeadline::CloseFlush, since + CLOSE_FLUSH_FALLBACK + ns)),
                "the close flush deadline is not held: {held:?}"
            );
            assert_eq!(oracle_at(runtime, now), None);
        }
        let peer = &runtime.peers[&generation];
        let cold = peer.cold.as_deref().unwrap();
        assert!(
            !cold
                .flush_target
                .is_some_and(|target| peer.io.flush_complete(target))
                && !cold.tls_grace,
            "the held terminal write flushed"
        );

        // The close timestamp replaced one second later.
        let replaced = since + Duration::from_secs(1);
        let peer = runtime.peers.get_mut(&generation).unwrap();
        peer.cold_mut().closing.as_mut().unwrap().decided = replaced;
        runtime
            .connections_at(since + CLOSE_FLUSH_FALLBACK + ns)
            .unwrap();
        runtime.settle_peer_deadlines(since + CLOSE_FLUSH_FALLBACK + ns);
        assert!(
            !ended(runtime, generation),
            "closed at the deadline of the replaced close"
        );
        let held = entries_of(runtime, generation);
        assert!(
            held.contains(&(
                PeerDeadline::CloseFlush,
                replaced + CLOSE_FLUSH_FALLBACK + ns
            )),
            "the close flush deadline did not slide to the replacement: {held:?}"
        );
        runtime
            .connections_at(replaced + CLOSE_FLUSH_FALLBACK)
            .unwrap();
        assert!(!ended(runtime, generation), "closed at two seconds");
        runtime
            .connections_at(replaced + CLOSE_FLUSH_FALLBACK + ns)
            .unwrap();
        let closed = ended(runtime, generation);
        runtime.limits.pass_facts = pass_facts;
        if let Some(peer) = runtime.peers.get(&generation) {
            peer.io.hold_output(false);
        }
        assert!(
            closed,
            "open past the close flush deadline of its replacement"
        );
        until(runtime, |r| !r.peers.contains_key(&generation));
    });
}

/// The process stops for longer than the credit wait after a pass read
/// its clock, and that pass then returns a credit (a connection's close
/// applied): the progress is the instant the credit returned, after the
/// stop, and a connection waiting for a credit is not closed at the next
/// pass for a wait the stop made.
#[test]
fn a_stop_inside_a_pass_does_not_spend_the_credit_wait() {
    with_runtime(128, |runtime, _| {
        let (other, _other_client) = connected(runtime, b"credit-returned");
        let (generation, _client) = connected(runtime, b"credit-waiting");
        let clock = crate::mono::Frozen::at(Instant::now());
        runtime.turn_at(clock.now()).unwrap();
        let since = clock.now();
        runtime
            .peers
            .get_mut(&generation)
            .unwrap()
            .cold_mut()
            .capacity_wait = Some(since);
        runtime.capacity_waiters += 1;
        runtime.pending_peers.insert(generation);
        // The stop is longer than the wait; the waiting connection's Keep
        // Alive (15 s) is not reached.
        let pass = since + CAPACITY_WAIT / 2;
        clock.advance(CAPACITY_WAIT + Duration::from_secs(3));
        runtime.pass_now = Some(pass);
        let returned = runtime
            .queue(Input::ConnectionClosed { connection: other })
            .and_then(|()| runtime.drain_inputs());
        runtime.pass_now = None;
        returned.unwrap();
        assert_eq!(
            runtime.credit_progress,
            clock.now(),
            "the credit progress is not the instant the credit returned"
        );
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !ended(runtime, generation),
            "a stop inside a pass spent the credit wait"
        );
    });
}
