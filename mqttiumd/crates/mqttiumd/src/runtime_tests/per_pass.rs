//! What the coordinator pays on every pass although nothing changed: the
//! connections the end of a pass looks up to arm their deadlines, the
//! wake-ups the entries of closed connections cause, and the clock
//! readings of a pass. Each is counted on the real runtime.
use super::*;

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
