//! The broker is stopped, and the clock goes on: a paused container, a machine
//! that swaps. A client that did nothing wrong is not closed for it, and one
//! that is gone is found all the same (`gaps`). The clock is the test's.
use super::admitted_open_deadline::closed_codes;
use super::external_release::connected;
use super::*;
use crate::gaps::{GRACE, look};
use crate::mono::Frozen;

/// A coordinator that runs, or does not.
struct Machine {
    clock: Frozen,
}

impl Machine {
    fn starts() -> Self {
        let clock = Frozen::at(Instant::now());
        look(clock.now());
        Self { clock }
    }

    fn pass(&self, runtime: &mut Runtime<'_>, after: Duration) {
        self.clock.advance(after);
        look(self.clock.now());
        runtime.turn_at(self.clock.now()).unwrap();
    }

    /// It takes a turn every 100 ms.
    fn runs(&self, runtime: &mut Runtime<'_>, time: Duration) {
        for _ in 0..time.as_millis() / 100 {
            self.pass(runtime, Duration::from_millis(100));
        }
    }
}

fn is_open(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    let peer = runtime.peers.get(&generation);
    peer.is_some_and(|peer| peer.closing().is_none())
}

/// The connection is gone, for `code`.
fn ended_for(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    generation: ConnectionGeneration,
    code: &str,
) -> bool {
    until(runtime, |r| !r.peers.contains_key(&generation));
    closed_codes(directory, generation) == [code]
}

/// The client of a Keep Alive of a minute is in the middle of a packet when the
/// broker stops for two minutes. A long pass, early in its silence, takes
/// nothing from it. The rest of the packet never comes: it is closed once the
/// broker has run for the time of a late read.
#[test]
fn a_client_in_the_middle_of_a_packet_is_not_closed_by_a_stop() {
    for version in [codec::Version::V311, codec::Version::V5] {
        with_runtime(128, |runtime, directory| {
            let (generation, mut client) = peer(runtime);
            let connect = codec::Connect {
                version,
                keep_alive: 60,
                ..connect_packet(b"in-a-packet")
            };
            runtime.connect(generation, connect).unwrap();
            until(runtime, |r| r.session_requests.is_empty());
            assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
            client.write_all(&[0x30, 10, 0, 1, b't', b'v']).unwrap();
            thread::sleep(Duration::from_millis(50));
            let machine = Machine::starts();
            machine.pass(runtime, Duration::from_millis(600));
            machine.runs(runtime, Duration::from_secs(60));
            machine.pass(runtime, Duration::from_secs(120));
            machine.runs(runtime, GRACE - Duration::from_millis(500));
            assert!(is_open(runtime, generation), "closed for the stop");
            machine.runs(runtime, Duration::from_secs(1));
            assert!(ended_for(runtime, directory, generation, "keep_alive"));
        });
    }
}

/// A packet waits for a credit while the store answers nothing. The broker stops
/// just before the end of that wait, and the store answers when it goes on.
#[test]
fn a_client_that_waits_for_a_credit_is_not_closed_by_a_stop() {
    for answers in [true, false] {
        let gate = Arc::new(TurnGate::default());
        let writer = TestWriter::DurableGated(Arc::clone(&gate));
        // The one place of the broker is that of the first message.
        with_runtime_layout(1, writer, Hooks::default(), |runtime, directory| {
            let (generation, mut client) = connected(runtime, b"waits", SessionExpiry::Never);
            gate.close();
            for id in 1..=3u8 {
                let packet = [0x32, 7, 0, 1, b't', 0, id, 0, b'v'];
                client.write_all(&packet).unwrap();
            }
            let waits = |r: &Runtime<'_>| {
                let cold = r.peers[&generation].cold.as_deref();
                cold.is_some_and(|cold| cold.capacity_wait.is_some())
            };
            until(runtime, waits);
            {
                let machine = Machine::starts();
                let credit = runtime.limits.settings.bounds.credit;
                machine.runs(runtime, credit - Duration::from_millis(500));
                machine.pass(runtime, Duration::from_secs(6));
                machine.runs(runtime, GRACE - Duration::from_millis(500));
                assert!(is_open(runtime, generation), "closed for the stop");
                if !answers {
                    machine.runs(runtime, Duration::from_secs(1));
                    assert!(!is_open(runtime, generation), "it waits for ever");
                }
            }
            gate.free();
            if answers {
                for id in 1..=3u8 {
                    let (kind, body) = served_frame(runtime, &mut client);
                    assert_eq!((kind, &body[..2]), (0x40, &[0, id][..]), "PUBACK");
                }
            } else {
                assert!(ended_for(runtime, directory, generation, "input_capacity"));
            }
        });
    }
}

/// The broker has 300 ms for what a closing TLS connection still has to say, and
/// 2 s for the last frame of any: it stops just before their end.
#[test]
fn a_stop_takes_nothing_of_the_end_of_an_output() {
    use crate::runtime::peer_deadlines::{TLS_TERMINAL_GRACE, deadline_of, fire_instant};
    with_runtime(128, |runtime, _| {
        let (generation, _client) = connected(runtime, b"last-frames", SessionExpiry::Never);
        let mut now = Instant::now();
        let run = |now: &mut Instant, time: Duration| {
            for _ in 0..time.as_millis() / 10 {
                *now += Duration::from_millis(10);
                look(*now);
            }
        };
        for (kind, span, strict) in [
            (PeerDeadline::TlsGrace, TLS_TERMINAL_GRACE, false),
            (PeerDeadline::CloseFlush, CLOSE_FLUSH_FALLBACK, true),
        ] {
            // What the stop before gave is used up.
            run(&mut now, 2 * GRACE);
            let peer = runtime.peers.get_mut(&generation).unwrap();
            peer.decide_close_for_test("normal_disconnect", now);
            peer.cold_mut().tls_grace = true;
            let due = |runtime: &Runtime<'_>| {
                let peer = &runtime.peers[&generation];
                let bounds = &runtime.limits.settings.bounds;
                deadline_of(peer, kind, runtime.started, runtime.progress_at, bounds)
            };
            let end = fire_instant(now, span, strict);
            assert_eq!(due(runtime), end, "{kind:?}");
            run(&mut now, span - Duration::from_millis(10));
            assert_eq!(due(runtime), end, "{kind:?}");
            now += Duration::from_secs(6);
            look(now);
            assert_eq!(due(runtime), Some(now + GRACE), "{kind:?}");
        }
    });
}
