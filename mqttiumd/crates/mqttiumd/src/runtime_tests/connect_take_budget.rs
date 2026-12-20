//! The broker's part of the CONNECT deadline: once the coordinator has
//! taken a CONNECT, what the broker does for it (the password check, a
//! hold for a policy reload, the session open) has a budget of the CONNECT
//! timeout measured from the take, not from the acceptance. The peer is not
//! charged for the broker's work. Each case takes its CONNECT one second
//! after its acceptance, on the coordinator's frozen clock.
use super::reconcile_schedules::{ALICE, alice, configure, turns_until, write_config_of};
use super::*;

/// How long after its acceptance each case takes its CONNECT.
const LATE_TAKE: Duration = Duration::from_secs(1);

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some() || peer.closing().is_some())
}

/// A CONNECT taken one second after its acceptance whose Will lookup the
/// store does not answer is still open three seconds after its acceptance,
/// and three seconds after its take; one nanosecond later it is answered
/// busy and closed: nothing was submitted for it
/// (`admitted_open_deadline`).
#[test]
fn a_slow_will_lookup_is_answered_busy_at_its_budget_from_the_take() {
    with_runtime(128, |runtime, _| {
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = clock.now();
        let requests = crate::wake::Wake::new();
        let (held, lane) = crate::wake::signalled_with_space(
            crate::writer::CONTROL_QUEUE,
            &requests,
            &runtime.wake.clone(),
        );
        let writers = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            clock.advance(LATE_TAKE);
            let taken = clock.now();
            runtime
                .connect(generation, connect_packet(b"slow-open"))
                .unwrap();
            for _ in 0..3 {
                runtime.turn_at(clock.now()).unwrap();
            }
            assert!(
                lane.ready_to_receive(),
                "the open's first step did not reach the held lane"
            );
            let ns = Duration::from_nanos(1);
            for (at, closed) in [
                (accepted + CONNECT_DEADLINE + ns, false),
                (taken + CONNECT_DEADLINE, false),
                (taken + CONNECT_DEADLINE + ns, true),
            ] {
                clock.advance(at - clock.now());
                runtime.turn_at(clock.now()).unwrap();
                assert_eq!(
                    ended(runtime, generation),
                    closed,
                    "{:?} after the acceptance, {:?} after the take",
                    at - accepted,
                    at - taken
                );
            }
        }));
        runtime.writer.threaded_mut().control_sender = writers;
        if let Err(payload) = outcome {
            std::panic::resume_unwind(payload);
        }
        turns_until(
            runtime,
            || clock.now(),
            |r| !r.peers.contains_key(&generation),
        );
        let mut read = Vec::new();
        client.read_to_end(&mut read).unwrap();
        assert_eq!(read, [0x20, 3, 0, 0x89, 0], "the busy answer, then the end");
    });
}

/// A CONNECT taken one second after its acceptance whose password check
/// has not answered is still open three seconds after its acceptance, and
/// three seconds after its take; one nanosecond later it is answered busy
/// and closing (`check_deadline_busy`).
#[test]
fn a_password_check_runs_on_the_take_clock() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = accepted_peer(runtime);
        let accepted = clock.now();
        clock.advance(LATE_TAKE);
        let taken = clock.now();
        runtime
            .wait_for_credentials(generation, alice(b"take-clock", codec::Version::V5))
            .unwrap();
        let ns = Duration::from_nanos(1);
        // The visits of the connections only: the verdict, which the
        // workers may have given, is not read.
        for (at, closed) in [
            (accepted + CONNECT_DEADLINE + ns, false),
            (taken + CONNECT_DEADLINE, false),
            (taken + CONNECT_DEADLINE + ns, true),
        ] {
            clock.advance(at - clock.now());
            runtime.connections_at(clock.now()).unwrap();
            assert_eq!(
                ended(runtime, generation) || runtime.peers[&generation].closing().is_some(),
                closed,
                "{:?} after the acceptance, {:?} after the take",
                at - accepted,
                at - taken
            );
        }
    });
}

/// A CONNECT taken one second after its acceptance, its password checked,
/// and held by a policy reload that stalls, is answered busy (MQTT 5 0x89)
/// three seconds after its take, not after its acceptance.
#[test]
fn a_connect_held_by_a_reload_is_answered_busy_at_its_budget_from_the_take() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (first, mut socket) = peer(runtime);
        runtime
            .wait_for_credentials(first, alice(b"take-reload-a1", codec::Version::V5))
            .unwrap();
        turns_until(runtime, Instant::now, |r| {
            r.session_requests.is_empty() && r.peers[&first].connected
        });
        assert_eq!(read_frame(&mut socket).1.get(1), Some(&0), "CONNACK");
        // A reload that narrows alice, and stalls.
        runtime.reload.test_deferrals = u32::MAX;
        write_config_of(
            directory,
            &[ALICE],
            Some("user alice\ntopic read nothing/#\n"),
        );
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        let clock = crate::mono::Frozen::at(Instant::now());
        let (held, mut client) = accepted_peer(runtime);
        let accepted = clock.now();
        clock.advance(LATE_TAKE);
        let taken = clock.now();
        runtime
            .wait_for_credentials(held, alice(b"take-reload-a2", codec::Version::V5))
            .unwrap();
        turns_until(runtime, || clock.now(), |r| r.reload_holds(held));
        let ns = Duration::from_nanos(1);
        for (at, answered) in [
            (accepted + CONNECT_DEADLINE + ns, false),
            (taken + CONNECT_DEADLINE, false),
            (taken + CONNECT_DEADLINE + ns, true),
        ] {
            clock.advance(at - clock.now());
            runtime.turn_at(clock.now()).unwrap();
            assert_eq!(
                !runtime.reload_holds(held),
                answered,
                "{:?} after the acceptance, {:?} after the take",
                at - accepted,
                at - taken
            );
        }
        let (first_byte, body) = read_frame(&mut client);
        assert_eq!((first_byte, body.get(1)), (0x20, Some(&0x89)), "busy");
    });
}
