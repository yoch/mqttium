//! A CONNECT whose password check has not answered within the broker's
//! budget from its take is answered busy (MQTT 5 reason 0x89, MQTT 3.1.1
//! return code 3) and then closed, as a CONNECT held by a reload is: the
//! client learns that the broker could not decide in time. A silent close
//! at the CONNECT deadline is left to an undecided session open
//! (`connect_take_budget`).
use super::reconcile_schedules::{
    ALICE, alice, configure, journal_of, turns_until, write_config_of,
};
use super::*;

/// Two CONNECTs taken at the same instant, MQTT 5 and MQTT 3.1.1, whose
/// verdicts the coordinator does not read (the visits of the connections
/// only, as when the workers hold the jobs past their deadline): both
/// still wait at the budget, and one nanosecond later each client reads
/// its busy CONNACK, its check is no longer pending, and its connection
/// is closed as answered busy.
#[test]
#[ignore = "the busy answer at the check's deadline is not in the code yet"]
fn a_password_check_past_its_budget_is_answered_busy_then_closed() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut cases = Vec::new();
        for (client_id, version, answer) in [
            (&b"late-check-5"[..], codec::Version::V5, 0x89u8),
            (&b"late-check-311"[..], codec::Version::V311, 3),
        ] {
            let (generation, client) = accepted_peer(runtime);
            runtime
                .wait_for_credentials(generation, alice(client_id, version))
                .unwrap();
            cases.push((generation, client, version, answer));
        }
        let taken = clock.now();
        clock.advance(taken + CONNECT_DEADLINE - clock.now());
        runtime.connections_at(clock.now()).unwrap();
        for (generation, _, version, _) in &cases {
            assert!(
                runtime.auth.is_waiting(*generation),
                "{version:?}: ended at its budget, not after it"
            );
        }
        clock.advance(Duration::from_nanos(1));
        runtime.connections_at(clock.now()).unwrap();
        let mut read = Vec::new();
        let mut owed = Vec::new();
        for (generation, client, version, answer) in &mut cases {
            assert!(
                !runtime.auth.is_waiting(*generation),
                "{version:?}: the check is still pending"
            );
            let frame = try_read_frame(client).map(|(first, body)| (first, body.get(1).copied()));
            read.push((*version, frame.map_err(|e| e.kind())));
            owed.push((*version, Ok((0x20, Some(*answer)))));
        }
        assert_eq!(
            read, owed,
            "the clients of a check past its budget did not read busy"
        );
        turns_until(
            runtime,
            || clock.now(),
            |r| cases.iter().all(|(g, ..)| !r.peers.contains_key(g)),
        );
        for (generation, client, version, _) in &mut cases {
            let mut byte = [0u8; 1];
            assert!(
                matches!(client.read(&mut byte), Ok(0) | Err(_)),
                "{version:?}: the connection was not closed after its answer"
            );
            let key = generation.get().to_string();
            let mine = |kind: &str| {
                journal_of(directory, kind)
                    .into_iter()
                    .filter(|r| r["connection"].as_str() == Some(key.as_str()))
                    .collect::<Vec<_>>()
            };
            let busy = mine("connect_busy");
            assert_eq!(busy.len(), 1, "{version:?}: {busy:?}");
            assert_eq!(busy[0]["details"]["stage"], "check_deadline", "{version:?}");
            let closed = mine("connection_closed");
            assert_eq!(closed.len(), 1, "{version:?}: {closed:?}");
            assert_eq!(closed[0]["details"]["code"], "server_busy", "{version:?}");
        }
    });
}
