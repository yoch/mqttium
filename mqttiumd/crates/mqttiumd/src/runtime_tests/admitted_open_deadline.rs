//! The CONNECT deadline reached after the password check has admitted the
//! client, while its session open is still in flight in the store. This
//! pins today's answer to that ordering. Its neighbour, a check still
//! running at the deadline, is answered busy:
//! `check_deadline_busy::a_password_check_past_its_budget_is_answered_busy_then_closed`.
//! The same open without a password check is closed silently too:
//! `connect_take_budget::a_slow_open_is_closed_silently_at_its_budget_from_the_take`.
use super::reconcile_schedules::{
    ALICE, alice, configure, journal_of, turns_until, write_config_of,
};
use super::*;

/// What the client of an admitted CONNECT whose session open is still in
/// flight reads at its CONNECT deadline, by protocol version: `None` is a
/// close with no CONNACK, `Some(code)` a CONNACK with that reason code or
/// return code, then the close. Today the connection is closed silently.
/// Answering busy, as the neighbouring ordering does, would be `Some(0x89)`
/// in MQTT 5 and `Some(3)` in MQTT 3.1.1.
const OWED_AT_THE_DEADLINE: [(&[u8], codec::Version, Option<u8>); 2] = [
    (b"open-late-5", codec::Version::V5, None),
    (b"open-late-311", codec::Version::V311, None),
];

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some() || peer.closing().is_some())
}

/// A CONNECT with alice's password, MQTT 5 and MQTT 3.1.1 each in a run of
/// its own: the check admits it and the session open reaches a store lane
/// the test holds, all before the coordinator's frozen clock moves. At its
/// budget from the take the connection is still open; one nanosecond later
/// it ends, and its client reads what `OWED_AT_THE_DEADLINE` says.
#[test]
fn an_admitted_connect_whose_open_is_in_flight_at_its_deadline() {
    for (client_id, version, owed) in OWED_AT_THE_DEADLINE {
        with_runtime(128, |runtime, directory| {
            configure(runtime, &write_config_of(directory, &[ALICE], None));
            let clock = crate::mono::Frozen::at(Instant::now());
            let (generation, mut client) = accepted_peer(runtime);
            let requests = crate::wake::Wake::new();
            let (held, lane) = crate::wake::signalled_with_space(
                crate::writer::CONTROL_QUEUE,
                &requests,
                &runtime.wake.clone(),
            );
            let writers =
                std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let taken = clock.now();
                runtime
                    .wait_for_credentials(generation, alice(client_id, version))
                    .unwrap();
                // The workers answer on their own time; the frozen clock
                // does not move while the test waits for the verdict to be
                // read and the open to reach the held lane.
                let patience = Instant::now() + PATIENCE;
                while runtime.auth.is_waiting(generation) || !lane.ready_to_receive() {
                    assert!(
                        Instant::now() < patience,
                        "{version:?}: the check did not admit, or the open did not reach the lane"
                    );
                    runtime.turn_at(clock.now()).unwrap();
                    thread::sleep(Duration::from_millis(1));
                }
                assert!(
                    !runtime.peers[&generation].connected,
                    "{version:?}: connected before its open was answered"
                );
                let ns = Duration::from_nanos(1);
                for (at, closed) in [
                    (taken + CONNECT_DEADLINE, false),
                    (taken + CONNECT_DEADLINE + ns, true),
                ] {
                    clock.advance(at - clock.now());
                    runtime.turn_at(clock.now()).unwrap();
                    assert_eq!(
                        ended(runtime, generation),
                        closed,
                        "{version:?}: {:?} after the take",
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
            if let Some(code) = owed {
                let frame = try_read_frame(&mut client)
                    .map(|(first, body)| (first, body.get(1).copied()))
                    .map_err(|e| e.kind());
                assert_eq!(frame, Ok((0x20, Some(code))), "{version:?}: CONNACK");
            }
            let mut byte = [0u8; 1];
            assert!(
                matches!(client.read(&mut byte), Ok(0) | Err(_)),
                "{version:?}: the client read a byte it was not owed"
            );
            let key = generation.get().to_string();
            let mine = |kind: &str| {
                journal_of(directory, kind)
                    .into_iter()
                    .filter(|r| r["connection"].as_str() == Some(key.as_str()))
                    .collect::<Vec<_>>()
            };
            // A busy answer is journalled as such and closes as answered
            // busy; a silent close is the CONNECT deadline's.
            let busy = mine("connect_busy");
            assert_eq!(
                busy.len(),
                usize::from(owed.is_some()),
                "{version:?}: {busy:?}"
            );
            let closed = mine("connection_closed");
            assert_eq!(closed.len(), 1, "{version:?}: {closed:?}");
            let code = if owed.is_some() {
                "server_busy"
            } else {
                "connect_deadline"
            };
            assert_eq!(closed[0]["details"]["code"], code, "{version:?}");
        });
    }
}
