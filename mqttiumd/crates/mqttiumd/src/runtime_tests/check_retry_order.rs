//! A password check across a reload: the source's slot of a check that
//! a reload ends without a hash is given back, and a verdict read in the
//! pass that also reloads serves its CONNECT under the table in force
//! when the decision is used, before that pass installs another; a retry
//! that finds the queue at depth takes the place of a cancelled job.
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

/// A check hashed under the first table, then a SIGHUP that keeps the
/// file: its verdict is retried and its job queued again, behind the
/// job of another check of the first table. With deadlines counted from
/// the take and a queue served in order, this is how a cancelled job
/// comes to sit ahead of a retry: the retried CONNECT closes, its job
/// stays queued, cancelled; the worker takes the job ahead and returns a
/// verdict of the first table; a new CONNECT fills the queue to its depth.
/// The drain that retries that verdict finds the queue at depth, one place
/// held by the cancelled job: the job gives its place up, the retry is
/// queued and its CONNECT is admitted, not answered busy. The workers take
/// jobs only when the test lets them (a test hook), so the order is the
/// one the model's trace names.
#[test]
fn a_retry_takes_the_place_of_a_closed_connects_requeued_job() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        // A line no check uses whose cost sets the queue's depth at the
        // workers' floor of two jobs.
        let per_iteration = runtime.auth.per_iteration().max(Duration::from_nanos(1));
        let iterations = u32::try_from(
            (CONNECT_DEADLINE + Duration::from_secs(1)).as_nanos() / per_iteration.as_nanos(),
        )
        .unwrap_or(u32::MAX)
        .min(crate::auth::passwd::MAX_ITERATIONS);
        let dave = format!(
            "dave:$7${iterations}$AAAAAAAAAAAAAAAA${}AA==",
            "A".repeat(84)
        );
        let lines = [ALICE, dave.as_str()];
        let install = |runtime: &mut Runtime<'_>| {
            let conf = write_config_of(directory, &lines, None);
            let (report, parsed) = crate::config::check_file(&conf).unwrap();
            let parsed = parsed.unwrap_or_else(|| panic!("{:?}", report.errors));
            runtime.auth.install(parsed.auth.clone());
        };
        install(runtime);
        assert_eq!(runtime.auth.depth(), crate::auth::pool::WORKERS);
        // B's check, hashed under the first table.
        let (b, b_client) = peer(runtime);
        runtime
            .wait_for_credentials(b, alice(b"requeued-b", codec::Version::V5))
            .unwrap();
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == 0 || !runtime.wake.is_pending() {
            assert!(Instant::now() < patience, "no verdict came back");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(20));
        // The workers take no job from now on but those the test allows.
        runtime.auth.allow_checks(Some(0));
        let (a, mut a_client) = peer(runtime);
        runtime
            .wait_for_credentials(a, alice(b"retried-a", codec::Version::V5))
            .unwrap();
        // The SIGHUP keeps the file; the drain retries B: queued behind A.
        install(runtime);
        runtime.drain_auth_results().unwrap();
        assert!(runtime.auth.is_waiting(b), "B was not queued again");
        // B's CONNECT closes: its queued job is cancelled and stays.
        drop(b_client);
        runtime.auth.forget(b);
        // A worker takes A's job (of the first table) and answers it.
        let hashed = runtime.auth.pool_counts().0;
        runtime.auth.allow_checks(Some(1));
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 == hashed || !runtime.wake.is_pending() {
            assert!(Instant::now() < patience, "A's verdict did not come back");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(20));
        // C fills the queue: B's cancelled job and C's.
        let (c, _c_client) = peer(runtime);
        runtime
            .wait_for_credentials(c, alice(b"queued-c", codec::Version::V5))
            .unwrap();
        assert!(runtime.auth.is_waiting(c), "C was not queued");
        // The drain retries A's verdict with the queue at depth.
        runtime.drain_auth_results().unwrap();
        assert!(
            runtime.auth.is_waiting(a),
            "A's retry was refused: the cancelled job kept its place"
        );
        runtime.auth.allow_checks(None);
        turns_until(runtime, Instant::now, |r| {
            !r.auth.is_waiting(a) && r.session_requests.is_empty()
        });
        let frame =
            try_read_frame(&mut a_client).map(|(first, body)| (first, body.get(1).copied()));
        assert_eq!(
            frame.map_err(|e| e.kind()),
            Ok((0x20, Some(0))),
            "A was not admitted"
        );
    });
}

/// The per-source bound, observed where admission and release happen: four
/// checks of `SOURCE` pending (their verdicts not read, so their slots
/// held), the fifth CONNECT of the address is answered busy at once while
/// the global queue has room, and a CONNECT of another address is queued.
/// Once one verdict of the address is read its slot is given back, and the
/// address's next CONNECT is queued again.
#[test]
fn the_per_source_bound_refuses_the_fifth_check_of_an_address() {
    use super::reconcile_schedules::journal_of;
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let bound = crate::auth::pool::PER_SOURCE;
        let checks: Vec<_> = (0..bound)
            .map(|n| checked_from_source(runtime, format!("bound-{n}").as_bytes()))
            .collect();
        for (n, (generation, _)) in checks.iter().enumerate() {
            assert!(
                runtime.auth.is_waiting(*generation),
                "check {n} of {bound} from the address was refused"
            );
        }
        assert_eq!(runtime.auth.source_held(SOURCE), bound);
        assert!(
            runtime.auth.queued_checks() < runtime.auth.depth(),
            "the global queue has no room: a refusal would not be the bound's"
        );
        let (fifth, _fifth_client) = checked_from_source(runtime, b"bound-fifth");
        assert!(
            !runtime.auth.is_waiting(fifth),
            "the fifth check of the address was queued"
        );
        let key = fifth.get().to_string();
        let busy: Vec<_> = journal_of(directory, "connect_busy")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert_eq!(busy.len(), 1, "{busy:?}");
        assert_eq!(busy[0]["details"]["stage"], "busy");
        assert_eq!(runtime.auth.source_held(SOURCE), bound);
        // Another address is not affected.
        let (other, _other_client) = peer(runtime);
        runtime.peers.get_mut(&other).unwrap().source =
            Some(std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 7, 2)));
        runtime
            .wait_for_credentials(other, alice(b"bound-other", codec::Version::V5))
            .unwrap();
        assert!(
            runtime.auth.is_waiting(other),
            "another address was refused"
        );
        // One verdict of the address read: its slot is given back.
        let first = checks[0].0;
        turns_until(runtime, Instant::now, |r| !r.auth.is_waiting(first));
        assert!(runtime.auth.source_held(SOURCE) < bound);
        let (again, _again_client) = checked_from_source(runtime, b"bound-again");
        assert!(
            runtime.auth.is_waiting(again),
            "the address's CONNECT after a released slot was refused"
        );
    });
}
