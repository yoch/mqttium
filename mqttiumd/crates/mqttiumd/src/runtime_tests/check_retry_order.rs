//! A password check across a reload: the source's slot of a check that
//! a reload ends without a hash is given back, and a verdict read in the
//! pass that also reloads serves its CONNECT under the table in force
//! when the decision is used, before that pass installs another.
use super::reconcile_schedules::{ALICE, BOB, alice, configure, turns_until, write_config_of};
use super::*;

/// The source every connection of these cases comes from.
const SOURCE: std::net::IpAddr = std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 7, 1));

/// A connection from `SOURCE` whose CONNECT, alice's, is queued for its
/// password check, and its client's end.
fn checked_from_source(
    runtime: &mut Runtime<'_>,
    client: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, socket) = peer(runtime);
    runtime.peers.get_mut(&generation).unwrap().source = Some(SOURCE);
    runtime
        .wait_for_credentials(generation, alice(client, codec::Version::V5))
        .unwrap();
    (generation, socket)
}

/// A check of a CONNECT from a source is under way when a reload removes
/// the password file: its verdict, of the replaced table, is checked
/// again and decided without a hash. The source's slot is given back
/// then: once a password file is in force again, the source has its
/// `PER_SOURCE` checks, none answered busy.
#[test]
fn a_retry_decided_without_a_hash_gives_back_its_sources_slot() {
    with_runtime(128, |runtime, directory| {
        let conf = write_config_of(directory, &[ALICE], None);
        configure(runtime, &conf);
        let (first, _first_client) = checked_from_source(runtime, b"retried");
        // The reload removes the file before the verdict is read.
        std::fs::write(&conf, "listener 1883 127.0.0.1\nallow_anonymous true\n").unwrap();
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        assert!(runtime.reload.event.is_some(), "the reload did not begin");
        turns_until(runtime, Instant::now, |r| {
            !r.auth.is_waiting(first) && r.reload.event.is_none()
        });
        assert_eq!(
            runtime.auth.pool_counts().0,
            1,
            "the verdict of the replaced table was hashed again"
        );
        // A password file again, then the source's full share of checks.
        write_config_of(directory, &[ALICE], None);
        runtime.reload.request.raise();
        runtime.reload_if_asked().unwrap();
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        let checks: Vec<_> = (0..crate::auth::pool::PER_SOURCE)
            .map(|n| checked_from_source(runtime, format!("after-{n}").as_bytes()))
            .collect();
        for (n, (generation, _)) in checks.iter().enumerate() {
            assert!(
                runtime.auth.is_waiting(*generation),
                "check {n} of {} from the source was answered busy: the retry kept a slot",
                crate::auth::pool::PER_SOURCE
            );
        }
    });
}

/// A verdict on the lane and a SIGHUP that removes its user, in one pass:
/// the pass reads the verdict before it reloads, and uses the decision at
/// once, under the table that computed it, which is still in force. The
/// reload that follows in the same pass then finds the connection live
/// and ends it, as it ends every connection its new table no longer
/// admits. A decision kept past the reload would leave the user connected
/// under a table that has no line for her.
#[test]
fn a_verdict_and_a_reload_of_one_pass_decide_under_the_table_in_force_at_use() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (generation, mut client) = peer(runtime);
        runtime
            .wait_for_credentials(generation, alice(b"same-pass", codec::Version::V5))
            .unwrap();
        // The verdict is pushed: hashed, then the worker's signal raised.
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == 0 || !runtime.wake.is_pending() {
            assert!(Instant::now() < patience, "no verdict came back");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(20));
        // The SIGHUP removes alice; the next pass reads the verdict and
        // the request.
        write_config_of(directory, &[BOB], None);
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        assert!(
            !runtime.auth.is_waiting(generation),
            "the pass did not read the verdict on the lane"
        );
        assert!(
            runtime.reload.event.is_some(),
            "the pass did not begin the reload"
        );
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_none_or(|p| p.version.is_some()),
            "the decision was not used in the pass that read it"
        );
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.session_requests.is_empty()
        });
        assert!(
            runtime
                .peers
                .get(&generation)
                .is_none_or(|p| p.closing().is_some() || p.retire_code().is_some()),
            "alice is connected under a table that has no line for her"
        );
        turns_until(runtime, Instant::now, |r| {
            !r.peers.contains_key(&generation)
        });
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest);
    });
}
