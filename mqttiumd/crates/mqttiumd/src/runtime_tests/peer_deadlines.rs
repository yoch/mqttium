//! The deadlines of the connections, armed at the instants their checks
//! first hold, so that a coordinator waits for them without its tick.
//!
//! Each case is driven on the real runtime and its threaded writer, with
//! the coordinator's clock frozen where the instant matters
//! (`mono::Frozen`): a deadline is checked one nanosecond before and at
//! its instant, and the wait a pass ends with is read from `after_pass`.
use super::*;

/// The removal of the coordinator's tick, for this thread until dropped.
struct Uncapped(bool);

impl Uncapped {
    fn on() -> Self {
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
        assert!(
            runtime.peers[&generation].pending,
            "the open is still held"
        );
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
        runtime.peers.get(&generation).inspect(|p| p.io.hold_output(false));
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
/// zero; once room returns, the publication is taken.
#[test]
fn a_due_obligation_blocked_on_a_full_lane_neither_hides_another_nor_spins() {
    with_runtime(128, |runtime, _| {
        let _uncapped = Uncapped::on();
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
        assert!(ended(runtime, silent), "the silent connection is open");
        assert!(
            !ended(runtime, waiting),
            "the waiting publication's window takes it: no reason to close"
        );
        assert!(
            runtime.peers[&waiting].deferred_publish().is_some(),
            "the publication was queued into a full lane"
        );
        let now = clock.now();
        let obligations = runtime.tick_obligations(now);
        assert!(
            obligations
                .iter()
                .all(|(name, _)| !PEER_OBLIGATIONS.contains(name)),
            "a connection's deadline still needs the tick: {obligations:?}"
        );
        // Room returns: the publication is taken.
        assert!(queued > 0);
        runtime.inputs.clear();
        runtime.connections_at(clock.now()).unwrap();
        assert!(
            runtime
                .peers
                .get(&waiting)
                .is_some_and(|peer| peer.deferred_publish().is_none()),
            "the publication still waits once room returned"
        );
        runtime.inputs.clear();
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
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|s| s.set(false));
        assert!(runtime.peers.contains_key(&generation), "the client stays");
        assert_eq!(
            end.wait_until(),
            Some(None),
            "an idle coordinator waits with a bound: {end:?}, obligations {:?}",
            runtime.tick_obligations(clock.now())
        );
        assert_eq!(
            super::super::start::owner_wait(runtime, false, false),
            Duration::MAX,
            "the single-owner poll of an idle coordinator is bounded"
        );
        assert_eq!(
            super::super::start::owner_wait(runtime, false, true),
            Duration::from_millis(1),
            "a parked write completion lost its bound"
        );
    });
}
