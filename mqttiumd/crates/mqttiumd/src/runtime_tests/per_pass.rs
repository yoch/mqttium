//! What the coordinator pays on every pass although nothing changed: the
//! places the end of a pass walks to arm the connections' deadlines, the
//! wake-ups the entries of closed connections cause, and the clock
//! readings of a pass. Each is counted on the real runtime.
use super::*;
use crate::runtime::peer_deadlines::PeerDeadline;
use crate::session_time::{SessionClock, TimeError};
use mqttiumd_store_api::SessionClockReading;

thread_local! {
    /// The readings of the session clock made on this thread.
    static SESSION_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The system session clock, its readings counted per thread.
struct Counted(crate::session_time::SystemClock);

impl SessionClock for Counted {
    fn read(&self) -> Result<SessionClockReading, TimeError> {
        SESSION_READS.with(|reads| reads.set(reads.get() + 1));
        self.0.read()
    }
    fn origin_status(&self) -> &'static str {
        self.0.origin_status()
    }
    fn fixed_domain(&self) -> Option<[u8; 32]> {
        self.0.fixed_domain()
    }
    fn reads_boottime(&self) -> bool {
        self.0.reads_boottime()
    }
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

/// Waits until the transport of `generation` holds a framed packet for
/// the coordinator, without a pass.
fn framed(runtime: &Runtime<'_>, generation: ConnectionGeneration) {
    let deadline = Instant::now() + PATIENCE;
    while !runtime.peers[&generation].io.has_pending_incoming() {
        assert!(Instant::now() < deadline, "the packet was not framed");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Passes until a frame arrives on `socket`; the passes made.
fn passes_until_frame(runtime: &mut Runtime<'_>, socket: &mut TcpStream) -> (u64, u8) {
    socket
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    let deadline = Instant::now() + PATIENCE;
    let mut passes = 0;
    loop {
        // The test's reading, not one of the coordinator's clock, unless
        // that clock is frozen.
        let now = if crate::mono::frozen() {
            crate::mono::now()
        } else {
            Instant::now()
        };
        runtime.turn_at(now).unwrap();
        passes += 1;
        if let Ok((first, _)) = try_read_frame(socket) {
            socket.set_read_timeout(Some(PATIENCE)).unwrap();
            return (passes, first);
        }
        assert!(Instant::now() < deadline, "no frame");
    }
}

/// Passes that each carry one PINGREQ of one connection among 200 idle
/// ones walk, at their end, only the connections left pending, not every
/// place the set of pending connections grew to while all 201, accepted
/// in one burst, were pending at once.
#[test]
fn the_end_of_a_pass_walks_only_the_connections_left_pending() {
    const IDLE: usize = 200;
    const ROUNDS: u64 = 20;
    let clock: Arc<dyn SessionClock> = Arc::new(crate::session_time::SystemClock::new().unwrap());
    with_runtime_sessions(
        128,
        256,
        TestWriter::Single(clock),
        Hooks::default(),
        |runtime, _| {
            // Frozen: the CONNECT deadlines of the burst do not pass however
            // slowly the machine establishes it.
            let _clock = crate::mono::Frozen::at(Instant::now());
            // Accepted in one burst, all pending at once, then established
            // in groups.
            let mut idle: Vec<_> = (0..=IDLE).map(|_| peer(runtime)).collect();
            assert_eq!(runtime.pending_peers.len(), IDLE + 1);
            for group in idle.chunks_mut(8) {
                for (generation, _) in group.iter() {
                    runtime
                        .connect(
                            *generation,
                            codec::Connect {
                                keep_alive: 60,
                                ..connect_packet(
                                    format!("per-pass-{}", generation.get()).as_bytes(),
                                )
                            },
                        )
                        .unwrap();
                }
                until(runtime, |r| {
                    r.session_requests.is_empty() && r.frames.is_empty()
                });
                for (_, socket) in group.iter_mut() {
                    assert_eq!(served_frame(runtime, socket).0, 0x20, "CONNACK");
                }
            }
            let (active, mut socket) = idle.pop().unwrap();
            for _ in 0..5 {
                runtime.turn_at(crate::mono::now()).unwrap();
            }
            let walked = SETTLE_WALKED.with(std::cell::Cell::get);
            let mut passes = 0;
            let mut pending = 0;
            for _ in 0..ROUNDS {
                socket.write_all(&[0xc0, 0]).unwrap();
                framed(runtime, active);
                let (made, first) = passes_until_frame(runtime, &mut socket);
                assert_eq!(first, 0xd0, "PINGRESP");
                passes += made;
                pending = pending.max(runtime.pending_peers.len());
            }
            let walked = SETTLE_WALKED.with(std::cell::Cell::get) - walked;
            eprintln!(
                "the end of {passes} passes ({ROUNDS} packets) walked {walked} places; \
             at most {pending} connections pending, {} connections",
                runtime.peers.len()
            );
            assert!(
                walked <= passes * (pending as u64).max(1),
                "the end of {passes} passes walked {walked} places for at most {pending} \
             connections pending"
            );
            drop(idle);
        },
    );
}

/// Closed connections whose deadlines were staggered, below the
/// compaction threshold, cause no wake-up of an idle coordinator at
/// their old instants: after a pass, the earliest connection deadline is
/// a live one.
#[test]
fn closed_connections_cause_no_wake_up_at_their_old_deadlines() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (live, _live_socket) = established(runtime, b"stale-live", 60);
        let closed: Vec<_> = (1..=5)
            .map(|n| established(runtime, format!("stale-closed-{n}").as_bytes(), n))
            .collect();
        // Past every idle shrink.
        clock.advance(Duration::from_millis(250));
        for _ in 0..3 {
            runtime.turn_at(clock.now()).unwrap();
        }
        for (generation, _) in &closed {
            runtime.close(*generation, "test_end").unwrap();
        }
        until(runtime, |r| {
            closed.iter().all(|(g, _)| !r.peers.contains_key(g))
        });
        runtime.turn_at(clock.now()).unwrap();
        let dead = runtime
            .peer_deadlines
            .entries()
            .filter(|(_, g, _)| !runtime.peers.contains_key(g))
            .count();
        assert!(
            runtime.peer_deadlines.len() <= PeerDeadline::ALL.len() * runtime.peers.len() + 64,
            "the closed connections' entries were compacted: no stale entry to observe"
        );
        // The earliest deadline a live connection owes.
        let live_due = |runtime: &Runtime<'_>, now: Instant| {
            let mut owed = Vec::new();
            for peer in runtime.peers.values() {
                runtime.scan_peer_deadlines(peer, now, &mut owed);
            }
            owed.into_iter().map(|(_, at)| at).min()
        };
        let expected = live_due(runtime, clock.now());
        // Each wake-up of the idle coordinator before that deadline, at
        // the earliest entry: for a closed connection when no entry of a
        // live one is due then (a live connection's entry is a lower bound
        // its pass revalidates).
        let mut wakes = Vec::new();
        let start = clock.now();
        for _ in 0..20 {
            let Some(at) = runtime.peer_deadlines.earliest() else {
                break;
            };
            if Some(at) >= expected {
                break;
            }
            let for_closed = runtime
                .peer_deadlines
                .entries()
                .filter(|(entry, ..)| *entry == at)
                .all(|(_, generation, _)| !runtime.peers.contains_key(&generation));
            wakes.push((at - start, for_closed));
            clock.advance(at - clock.now());
            runtime.turn_at(clock.now()).unwrap();
        }
        let for_closed: Vec<_> = wakes
            .iter()
            .filter(|(_, closed)| *closed)
            .map(|(at, _)| *at)
            .collect();
        eprintln!(
            "{dead} entries of closed connections; wake-ups (since the closes, for closed \
             connections only): {wakes:?}; live earliest {:?}",
            expected.map(|at| at - start)
        );
        assert!(
            for_closed.is_empty(),
            "an idle coordinator woke {} times for closed connections only: {for_closed:?}",
            for_closed.len()
        );
        assert_eq!(runtime.peer_deadlines.earliest(), expected);
        assert!(runtime.peers.contains_key(&live));
    });
}

/// The clock readings of the coordinator's pass, the wait it chooses
/// included, beyond the one the served loop makes for it: none, for a
/// pass that takes one QoS 1 PUBLISH as for an idle pass.
#[test]
fn a_pass_reads_no_clock_beyond_its_own_reading() {
    let clock: Arc<dyn SessionClock> =
        Arc::new(Counted(crate::session_time::SystemClock::new().unwrap()));
    with_runtime_clock(128, clock, |runtime, _| {
        let (generation, mut socket) = established(runtime, b"clock-reads", 60);
        for _ in 0..5 {
            runtime.turn_at(crate::mono::now()).unwrap();
        }
        // One pass as the served loop makes it, the loop's own reading
        // excluded: the pass and the wait it chooses.
        let pass = |runtime: &mut Runtime<'_>| {
            let now = Instant::now();
            let mono = crate::mono::reads();
            let session = SESSION_READS.with(std::cell::Cell::get);
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let _ = runtime.wait_until(now);
            (
                runtime.progress != before,
                crate::mono::reads() - mono,
                SESSION_READS.with(std::cell::Cell::get) - session,
            )
        };
        let idle = pass(runtime);
        assert!(!idle.0, "the idle pass made progress");
        let ingress = runtime.peers[&generation].ingress;
        socket.write_all(&[0x32, 7]).unwrap();
        socket.write_all(&publish_body(1)).unwrap();
        framed(runtime, generation);
        let publish = pass(runtime);
        assert!(
            runtime.peers[&generation].ingress > ingress,
            "the pass did not take the PUBLISH"
        );
        let mono = crate::mono::reads();
        let (passes, first) = passes_until_frame(runtime, &mut socket);
        assert_eq!(first, 0x40, "PUBACK");
        let after = crate::mono::reads() - mono;
        eprintln!(
            "clock readings in a pass (coordinator clock, session clock): \
             idle {:?}, one QoS 1 PUBLISH {:?}; coordinator clock over the {passes} \
             passes to its PUBACK: {after}",
            (idle.1, idle.2),
            (publish.1, publish.2)
        );
        // The session clock is read by every drain of a test build, for
        // the message clock (`Runtime::refresh_message_clock`); a product
        // build reads it only when that clock is owed.
        assert_eq!(idle.1, 0, "an idle pass reads the coordinator's clock");
        assert_eq!(
            publish.1, 0,
            "a pass that takes one QoS 1 PUBLISH reads the coordinator's clock"
        );
    });
}
