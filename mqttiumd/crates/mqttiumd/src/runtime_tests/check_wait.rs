//! The wait of a CONNECT for a place in the password check pool: whose turn
//! it is, what ends the wait, and what a CONNECT that waits holds. The
//! workers take checks only when a case lets them (a test hook), so every
//! step is the case's own.
use super::check_pool_schedules::{costly_line, dave_costing, reinstall};
use super::check_pool_shutdown::cheap_line;
use super::reconcile_schedules::{alice, configure, journal_of, turns_until, write_config_of};
use super::*;
use crate::auth::gate::{
    AuthState, STAGE_POOL_UNAVAILABLE, STAGE_QUEUE_WAIT_FULL, STAGE_SOURCE_WAIT_FULL,
};
use crate::auth::passwd::{MAX_ITERATIONS, pbkdf2_sha512};
use crate::auth::pool::WORKERS;
use crate::settings::PER_SOURCE;
use std::net::{IpAddr, Ipv4Addr};

const A: IpAddr = address(1);
const B: IpAddr = address(2);
const C: IpAddr = address(3);

const fn address(n: u8) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(127, 0, 9, n))
}

/// Alice in the password file, and no check taken by a worker until
/// `one_check` or `allow_checks`.
fn held(runtime: &mut Runtime<'_>, directory: &Path) {
    let line = cheap_line("alice", "alice-pw");
    configure(runtime, &write_config_of(directory, &[&line], None));
    runtime.auth.allow_checks(Some(0));
}

/// `held`, with a line beside alice's whose checks outlast the CONNECT
/// budget: the queue holds the two checks of the workers' floor.
fn held_on_two_places(runtime: &mut Runtime<'_>, directory: &Path) {
    held(runtime, directory);
    let costly = dave_costing(runtime, CONNECT_DEADLINE + Duration::from_secs(1));
    reinstall(
        runtime,
        directory,
        &[&cheap_line("alice", "alice-pw"), &costly],
    );
    assert_eq!(runtime.auth.depth(), WORKERS);
}

/// `mqttiumd_auth_per_source`, before any check.
fn per_source(runtime: &mut Runtime<'_>, checks: u8) {
    let auth = std::mem::replace(
        &mut runtime.auth,
        AuthState::new(Vec::new(), CONNECT_DEADLINE),
    );
    runtime.auth = auth.with_per_source(checks);
}

/// A connection from `source` whose CONNECT, alice's, was taken, and its
/// client's end.
fn taken(
    runtime: &mut Runtime<'_>,
    source: IpAddr,
    client: &str,
    version: codec::Version,
) -> (ConnectionGeneration, TcpStream) {
    let made = peer(runtime);
    take(runtime, source, client, version, made)
}

/// `taken`, its budget the product's.
fn taken_on_budget(
    runtime: &mut Runtime<'_>,
    source: IpAddr,
    client: &str,
    version: codec::Version,
) -> (ConnectionGeneration, TcpStream) {
    let made = accepted_peer(runtime);
    take(runtime, source, client, version, made)
}

fn take(
    runtime: &mut Runtime<'_>,
    source: IpAddr,
    client: &str,
    version: codec::Version,
    (generation, socket): (ConnectionGeneration, TcpStream),
) -> (ConnectionGeneration, TcpStream) {
    runtime.peers.get_mut(&generation).unwrap().source = Some((source, 0).into());
    runtime
        .wait_for_credentials(generation, alice(client.as_bytes(), version))
        .unwrap();
    (generation, socket)
}

/// A CONNECT of alice from `source` submitted as the take submits it, of a
/// connection only the check knows: whether it is checked or waits, or the
/// stage of its refusal.
fn submitted(
    runtime: &mut Runtime<'_>,
    source: IpAddr,
) -> Result<ConnectionGeneration, &'static str> {
    runtime.generation = runtime.generation.checked_next().unwrap();
    let generation = runtime.generation;
    if runtime.auth.promote_first() {
        runtime.promote_checks().unwrap();
    }
    let connect = alice(
        format!("c{}", generation.get()).as_bytes(),
        codec::Version::V5,
    );
    let deadline = Instant::now() + Duration::from_secs(3600);
    runtime
        .auth
        .submit(
            generation,
            0,
            connect,
            Some(source),
            deadline,
            &runtime.wake,
        )
        .map(|()| generation)
        .map_err(|busy| busy.stage)
}

/// Lets a worker take one check, and waits for its verdict on the lane.
fn one_check(runtime: &mut Runtime<'_>) {
    let sent = runtime.auth.check_progress().1;
    runtime.auth.allow_checks(Some(1));
    let patience = Instant::now() + PATIENCE;
    while runtime.auth.check_progress().1 == sent {
        assert!(Instant::now() < patience, "no verdict came back");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The first byte of the client's CONNACK and its return code.
fn answer(client: &mut TcpStream) -> Result<(u8, Option<u8>), std::io::ErrorKind> {
    try_read_frame(client)
        .map(|(first, body)| (first, body.get(1).copied()))
        .map_err(|e| e.kind())
}

/// The stage of each `connect_busy` record of `generation`.
fn busy_stages(directory: &Path, generation: ConnectionGeneration) -> Vec<String> {
    let key = generation.get().to_string();
    journal_of(directory, "connect_busy")
        .into_iter()
        .filter(|r| r["connection"].as_str() == Some(key.as_str()))
        .map(|r| r["details"]["stage"].as_str().unwrap().to_owned())
        .collect()
}

/// A queue of two places, both taken, and three addresses with CONNECTs
/// that wait: each place given back goes to the next address in turn, and
/// to the oldest CONNECT of that address. The one that sent the most, first,
/// gets one turn like the others.
#[test]
fn the_places_of_the_pool_go_to_the_waiting_addresses_in_turn() {
    with_runtime(128, |runtime, directory| {
        held_on_two_places(runtime, directory);
        let mut names = Vec::new();
        for (source, name) in [
            (A, "a1"),
            (A, "a2"),
            (A, "a3"),
            (A, "a4"),
            (A, "a5"),
            (B, "b1"),
            (B, "b2"),
            (C, "c1"),
        ] {
            names.push((submitted(runtime, source).unwrap(), name));
        }
        let placed = |runtime: &Runtime<'_>| -> Vec<&str> {
            names
                .iter()
                .filter(|(generation, _)| runtime.auth.in_pool(*generation))
                .map(|(_, name)| *name)
                .collect()
        };
        assert_eq!(placed(runtime), ["a1", "a2"]);
        let mut seen = placed(runtime);
        let mut turns = Vec::new();
        for _ in 0..6 {
            one_check(runtime);
            runtime.turn_at(Instant::now()).unwrap();
            for name in placed(runtime) {
                if !seen.contains(&name) {
                    seen.push(name);
                    turns.push(name);
                }
            }
        }
        assert_eq!(turns, ["a3", "b1", "c1", "a4", "b2", "a5"]);
        assert_eq!(runtime.auth.counters().deferred_enqueued, 6);
        assert_eq!(runtime.auth.counters().deferred_promoted, 6);
    });
}

/// A CONNECT taken after others wait does not pass them, though the pool
/// would take it: not the one whose turn it is, when a worker made room in
/// the full queue and signalled nothing yet; nor the older ones of its own
/// address, when that address gave a slot back in the same pass.
#[test]
fn a_new_connect_does_not_pass_those_that_wait() {
    with_runtime(128, |runtime, directory| {
        held_on_two_places(runtime, directory);
        let [_, _, waiting] = [(); 3].map(|()| submitted(runtime, A).unwrap());
        assert!(!runtime.auth.in_pool(waiting));
        // A worker takes a check: the queue has a place, the verdict is not
        // read.
        one_check(runtime);
        assert_eq!(runtime.auth.queued_checks(), 1);
        let new = submitted(runtime, B).unwrap();
        assert!(
            runtime.auth.in_pool(waiting) && !runtime.auth.in_pool(new),
            "the new CONNECT took the place of the one whose turn it was"
        );
    });
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        let placed: Vec<_> = (0..PER_SOURCE)
            .map(|_| submitted(runtime, A).unwrap())
            .collect();
        let waiting = submitted(runtime, A).unwrap();
        assert!(!runtime.auth.in_pool(waiting));
        runtime.auth.forget(placed[0]);
        let new = submitted(runtime, A).unwrap();
        assert!(
            runtime.auth.in_pool(waiting) && !runtime.auth.in_pool(new),
            "the new CONNECT took the slot of an older one of its address"
        );
    });
}

/// One address alone fills its half of the waiting room and no more: its
/// next CONNECT is refused at once, and those of other addresses wait. Only
/// several addresses together fill the room, and the excess is refused at
/// once; a CONNECT that leaves the room makes a place there.
#[test]
fn one_address_never_keeps_the_others_out_of_the_waiting_room() {
    with_runtime(128, |runtime, directory| {
        held_on_two_places(runtime, directory);
        let bounds = runtime.auth.wait_bounds();
        assert_eq!((bounds.total, bounds.per_source), (128, 64));
        for n in 0..WORKERS + bounds.per_source {
            assert!(submitted(runtime, A).is_ok(), "CONNECT {n} of the address");
        }
        assert_eq!(runtime.auth.deferred_of(A), bounds.per_source);
        assert_eq!(submitted(runtime, A), Err(STAGE_SOURCE_WAIT_FULL));
        let others: Vec<_> = (0..bounds.total - bounds.per_source)
            .map(|n| address(100 + u8::try_from(n).unwrap()))
            .map(|source| {
                submitted(runtime, source)
                    .unwrap_or_else(|stage| panic!("{source} was kept out: {stage}"))
            })
            .collect();
        assert_eq!(submitted(runtime, B), Err(STAGE_QUEUE_WAIT_FULL));
        assert_eq!(submitted(runtime, A), Err(STAGE_SOURCE_WAIT_FULL));
        let counters = runtime.auth.counters();
        assert_eq!((counters.busy_source_cap, counters.busy_global_cap), (2, 1));
        assert_eq!(counters.deferred_enqueued, bounds.total as u64);
        runtime.auth.forget(others[0]);
        assert!(submitted(runtime, B).is_ok());
    });
}

/// `mqttiumd_auth_per_source` is the number of checks an address has in the
/// pool, at both of its bounds.
#[test]
fn an_address_has_as_many_checks_in_the_pool_as_the_setting_says() {
    for checks in [1, 64] {
        with_runtime(128, |runtime, directory| {
            held(runtime, directory);
            per_source(runtime, checks);
            for _ in 0..checks {
                let placed = submitted(runtime, A).unwrap();
                assert!(runtime.auth.in_pool(placed), "{checks}");
            }
            let next = submitted(runtime, A).unwrap();
            assert!(!runtime.auth.in_pool(next), "{checks}");
            assert_eq!(runtime.auth.source_held(A), checks);
        });
    }
}

/// CONNECTs whose budget ends while they wait for a place in the pool are
/// answered busy then, MQTT 5 and MQTT 3.1.1, as the one whose check is in
/// the pool, and closed; nothing was hashed for them, and nothing of their
/// address is held any more.
#[test]
fn a_connect_whose_budget_ends_while_it_waits_for_a_place_is_answered_busy() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let clock = crate::mono::Frozen::at(Instant::now());
        let mut clients = Vec::new();
        for (client, version, code) in [
            ("in-the-pool", codec::Version::V5, 0x89),
            ("waits-5", codec::Version::V5, 0x89),
            ("waits-311", codec::Version::V311, 3),
        ] {
            let (generation, socket) = taken_on_budget(runtime, A, client, version);
            clients.push((generation, socket, client, code));
        }
        assert_eq!(
            (runtime.auth.source_held(A), runtime.auth.deferred_of(A)),
            (1, 2)
        );
        clock.advance(CONNECT_DEADLINE);
        runtime.turn_at(clock.now()).unwrap();
        for (generation, _, client, _) in &clients {
            assert!(
                runtime.auth.is_waiting(*generation),
                "{client}: ended at its budget, not after it"
            );
        }
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!runtime.auth.has_waiting());
        assert_eq!(
            (runtime.auth.source_held(A), runtime.auth.deferred_of(A)),
            (0, 0)
        );
        assert_eq!(runtime.auth.counters().busy_deadline, 3);
        assert_eq!(runtime.auth.counters().deferred_promoted, 0);
        for (generation, socket, client, code) in &mut clients {
            assert_eq!(answer(socket), Ok((0x20, Some(*code))), "{client}");
            assert_eq!(
                busy_stages(directory, *generation),
                ["check_deadline"],
                "{client}"
            );
        }
        turns_until(runtime, || clock.now(), |r| r.peers.is_empty());
        assert_eq!(runtime.auth.pool_counts().0, 0, "a password was hashed");
    });
}

/// The slot of a check whose CONNECT reached its budget goes to the CONNECT
/// of its address that still waits, in the turn that ends the first: no
/// verdict will come to signal that place, and nothing else may.
#[test]
fn the_slot_of_a_check_ended_by_its_budget_goes_to_a_connect_that_waits() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let clock = crate::mono::Frozen::at(Instant::now());
        let (first, _first_client) = taken_on_budget(runtime, A, "first", codec::Version::V5);
        clock.advance(Duration::from_secs(1));
        let (second, mut client) = taken_on_budget(runtime, A, "second", codec::Version::V5);
        clock.advance(CONNECT_DEADLINE - Duration::from_secs(1) + Duration::from_nanos(1));
        assert!(!runtime.auth.in_pool(second));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!runtime.auth.is_waiting(first));
        assert!(
            runtime.auth.in_pool(second),
            "the slot was given back and nobody got it"
        );
        // The ended check is still in the queue: a worker drops it first.
        runtime.auth.allow_checks(None);
        turns_until(
            runtime,
            || clock.now(),
            |r| !r.auth.is_waiting(second) && r.session_requests.is_empty(),
        );
        assert_eq!(answer(&mut client), Ok((0x20, Some(0))));
    });
}

/// A CONNECT whose check could not end before its deadline is answered busy
/// before it: the clock of the run stands still, so its deadline does not
/// come. Its slot goes to the CONNECT of its address that waits.
#[test]
fn a_connect_without_the_time_for_its_check_is_answered_busy_before_its_deadline() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        // dave's check takes about a second on this machine, or as long as the
        // file may ask for; its CONNECT has a quarter of that.
        const SAMPLE: u32 = 2_000;
        let sample = (0..5)
            .map(|_| {
                let begun = Instant::now();
                std::hint::black_box(pbkdf2_sha512(b"pw", b"salt", SAMPLE));
                begun.elapsed()
            })
            .min()
            .unwrap();
        let samples = u32::try_from(Duration::from_secs(1).as_nanos() / sample.as_nanos())
            .unwrap()
            .min(MAX_ITERATIONS / SAMPLE);
        let costly = costly_line("dave", samples * SAMPLE);
        let lines = [&cheap_line("alice", "alice-pw"), &costly];
        reinstall(runtime, directory, &lines.map(String::as_str));
        runtime.auth.allow_checks(None);
        let clock = crate::mono::Frozen::at(Instant::now());
        let budget = std::mem::replace(
            &mut runtime.limits.settings.bounds.connect,
            sample * samples / 4,
        );
        let (late, mut late_client) = accepted_peer(runtime);
        runtime.peers.get_mut(&late).unwrap().source = Some((A, 0).into());
        let mut connect = alice(b"late", codec::Version::V5);
        connect.credentials.user_name = Some("dave".into());
        runtime.wait_for_credentials(late, connect).unwrap();
        runtime.limits.settings.bounds.connect = budget;
        let (next, mut next_client) = taken_on_budget(runtime, A, "next", codec::Version::V5);
        assert!(!runtime.auth.in_pool(next));
        turns_until(
            runtime,
            || clock.now(),
            |r| !r.auth.is_waiting(next) && r.session_requests.is_empty(),
        );
        assert_eq!(answer(&mut late_client), Ok((0x20, Some(0x89))));
        assert_eq!(busy_stages(directory, late), ["check_deadline"]);
        assert_eq!(answer(&mut next_client), Ok((0x20, Some(0))));
        assert_eq!(runtime.auth.counters().busy_deadline, 1);
        assert_eq!(runtime.auth.source_held(A), 0);
    });
}

/// The same when the connection whose check held the slot closes: the pass
/// that reads its end gives the slot to the CONNECT that waits.
#[test]
fn the_slot_of_a_connection_that_closes_goes_to_a_connect_that_waits() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let (first, first_client) = taken(runtime, A, "closes", codec::Version::V5);
        let (second, _client) = taken(runtime, A, "waits", codec::Version::V5);
        assert!(!runtime.auth.in_pool(second));
        drop(first_client);
        turns_until(runtime, Instant::now, |r| !r.auth.is_waiting(first));
        assert!(
            runtime.auth.in_pool(second),
            "the pass ended with the slot free and a CONNECT waiting for it"
        );
        assert_eq!(runtime.auth.source_held(A), 1);
    });
}

/// A reload that removes the password file decides, in its own turn and
/// without a check, the CONNECT that waits for a place: the workers are held
/// all along. The CONNECT whose check is in the pool is decided when its
/// verdict, of the table that went, is read.
#[test]
fn a_reload_that_removes_the_password_file_decides_the_connects_that_wait() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let (placed, mut placed_client) = taken(runtime, A, "placed", codec::Version::V5);
        let (waits, mut client) = taken(runtime, A, "waits", codec::Version::V5);
        std::fs::write(
            directory.join("mosquitto.conf"),
            "listener 1883 127.0.0.1\nallow_anonymous true\n",
        )
        .unwrap();
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        assert!(
            !runtime.auth.is_waiting(waits),
            "still waiting for a check it does not need"
        );
        assert!(runtime.auth.in_pool(placed));
        turns_until(runtime, Instant::now, |r| {
            r.reload.event.is_none() && r.session_requests.is_empty()
        });
        assert_eq!(answer(&mut client), Ok((0x20, Some(0))));
        assert_eq!(runtime.auth.pool_counts().0, 0);
        one_check(runtime);
        turns_until(runtime, Instant::now, |r| {
            !r.auth.is_waiting(placed) && r.session_requests.is_empty()
        });
        assert_eq!(answer(&mut placed_client), Ok((0x20, Some(0))));
        assert_eq!(runtime.auth.pool_counts().0, 1);
    });
}

/// A reload changes alice's password while two of her CONNECTs are pending,
/// one in the pool with the old password, one waiting with the new: the
/// first is checked again under the new table and refused, the second is
/// checked once, under the new table, and accepted.
#[test]
fn a_connect_that_waits_is_checked_once_under_the_table_a_reload_installed() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let (old, mut old_client) = taken(runtime, A, "old-password", codec::Version::V5);
        let (new, mut new_client) = peer(runtime);
        runtime.peers.get_mut(&new).unwrap().source = Some((A, 0).into());
        let mut connect = alice(b"new-password", codec::Version::V5);
        connect.credentials.password = Some(zeroize::Zeroizing::new(b"alice-new".to_vec()).into());
        runtime.wait_for_credentials(new, connect).unwrap();
        write_config_of(directory, &[&cheap_line("alice", "alice-new")], None);
        runtime.reload.request.raise();
        runtime.turn_at(Instant::now()).unwrap();
        turns_until(runtime, Instant::now, |r| r.reload.event.is_none());
        assert!(runtime.auth.is_waiting(new) && !runtime.auth.in_pool(new));
        runtime.auth.allow_checks(None);
        turns_until(runtime, Instant::now, |r| {
            !r.auth.has_waiting() && r.session_requests.is_empty()
        });
        assert_eq!(answer(&mut old_client), Ok((0x20, Some(0x87))));
        assert_eq!(answer(&mut new_client), Ok((0x20, Some(0))));
        assert_eq!(
            runtime.auth.pool_counts().0,
            3,
            "one check of the first table, two of the second"
        );
        assert!(!runtime.auth.is_waiting(old));
    });
}

/// Two checks of one address, their verdicts of a replaced table read when
/// the queue is full: both give their slots up and wait again, in the order
/// they were taken, before a CONNECT of the address taken since. A place
/// freed goes to the first.
#[test]
fn retries_that_wait_again_keep_the_order_of_their_address() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        let [first, second] = [(); 2].map(|()| submitted(runtime, A).unwrap());
        one_check(runtime);
        one_check(runtime);
        let costly = dave_costing(runtime, CONNECT_DEADLINE + Duration::from_secs(1));
        reinstall(
            runtime,
            directory,
            &[&cheap_line("alice", "alice-pw"), &costly],
        );
        let others = [(); WORKERS].map(|()| submitted(runtime, B).unwrap());
        assert_eq!(runtime.auth.queued_checks(), runtime.auth.depth());
        runtime.drain_auth_results().unwrap();
        assert_eq!(
            (runtime.auth.source_held(A), runtime.auth.deferred_of(A)),
            (0, 2)
        );
        let third = submitted(runtime, A).unwrap();
        let mut turns = Vec::new();
        for other in others {
            runtime.auth.forget(other);
            runtime.turn_at(Instant::now()).unwrap();
            turns.push([first, second, third].map(|c| runtime.auth.in_pool(c)));
        }
        assert_eq!(turns, [[true, false, false], [true, true, false]]);
    });
}

/// A CONNECT waits only while a check in the pool will end and give it a
/// place. With none there, and a pool that takes nothing, a new CONNECT is
/// answered busy at once; so is one that waited when the last check in the
/// pool goes.
#[test]
fn a_connect_does_not_wait_for_a_pool_that_takes_nothing() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let (placed, _placed_client) = taken(runtime, A, "placed", codec::Version::V5);
        let (waited, mut waited_client) = taken(runtime, A, "waited", codec::Version::V5);
        assert!(runtime.auth.is_waiting(waited) && !runtime.auth.in_pool(waited));
        runtime.auth.refuse_checks();
        runtime.auth.forget(placed);
        runtime.turn_at(Instant::now()).unwrap();
        let (new, mut new_client) = taken(runtime, B, "new", codec::Version::V5);
        for (generation, client) in [(waited, &mut waited_client), (new, &mut new_client)] {
            assert!(!runtime.auth.is_waiting(generation));
            assert_eq!(answer(client), Ok((0x20, Some(0x89))));
            assert_eq!(busy_stages(directory, generation), [STAGE_POOL_UNAVAILABLE]);
        }
        assert_eq!(runtime.auth.source_held(A), 0);
    });
}

/// The orderly stop ends the CONNECTs that wait as any other taken and
/// unanswered: nothing is offered to them, busy included, none gets the
/// place of another, and no password is hashed.
#[test]
fn a_stop_offers_nothing_to_the_connects_that_wait() {
    with_runtime(128, |runtime, directory| {
        held(runtime, directory);
        per_source(runtime, 1);
        let mut clients: Vec<_> = (0..4)
            .map(|n| taken(runtime, A, &format!("c{n}"), codec::Version::V5))
            .collect();
        assert_eq!(runtime.auth.deferred_of(A), 3);
        runtime.shutdown_within(Duration::from_secs(5)).unwrap();
        assert!(!runtime.auth.has_waiting());
        assert_eq!(runtime.auth.counters().deferred_promoted, 0);
        assert_eq!(runtime.auth.pool_counts().0, 0);
        assert!(journal_of(directory, "connect_busy").is_empty());
        for (_, client) in &mut clients {
            let mut read = Vec::new();
            let _ = client.read_to_end(&mut read);
            assert!(read.is_empty(), "{read:02x?}");
        }
    });
}
