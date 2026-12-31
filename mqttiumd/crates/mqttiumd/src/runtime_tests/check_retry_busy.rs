//! A verdict of a replaced table whose new check cannot be queued, for a
//! connection already closing: the retry is refused, and the connection
//! is not answered busy on top of its close.
use super::reconcile_schedules::{
    ALICE, alice, configure, journal_of, turns_until, write_config_of,
};
use super::*;

/// Alice's verdict is on the lane when the tables are installed again
/// (a new table generation, the same file), so the next read retries it;
/// the queue refuses every job, as a full one does, so the retry is
/// answered busy; and the connection is closing before that read. The read
/// writes no busy CONNACK and records no busy refusal: the connection
/// closes once, under the code it was closing with.
#[test]
fn a_refused_retry_of_a_closing_connection_answers_nothing() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (generation, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(generation, alice(b"closing-retry", codec::Version::V5))
            .unwrap();
        // The verdict is pushed: hashed, then the worker's signal raised.
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == 0 || !runtime.wake.is_pending() {
            assert!(Instant::now() < patience, "no verdict came back");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(20));
        let scopes = runtime.auth.scopes().to_vec();
        runtime.auth.install(scopes);
        runtime.auth.refuse_checks();
        runtime
            .peers
            .get_mut(&generation)
            .unwrap()
            .set_closing("packet_refused", &runtime.clock)
            .unwrap();
        runtime.pending_peers.insert(generation);
        runtime.drain_auth_results().unwrap();
        assert!(
            !runtime.auth.is_waiting(generation),
            "the verdict was not read"
        );
        turns_until(runtime, Instant::now, |r| {
            !r.peers.contains_key(&generation)
        });
        let mut written = Vec::new();
        let _ = client.read_to_end(&mut written);
        let key = generation.get().to_string();
        let mine = |kind: &str| {
            journal_of(directory, kind)
                .into_iter()
                .filter(|r| r["connection"].as_str() == Some(key.as_str()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            (written, mine("connect_busy")),
            (Vec::new(), Vec::new()),
            "a closing connection was answered busy"
        );
        let closed = mine("connection_closed");
        assert_eq!(closed.len(), 1, "{closed:?}");
        assert_eq!(closed[0]["details"]["code"], "packet_refused");
    });
}
