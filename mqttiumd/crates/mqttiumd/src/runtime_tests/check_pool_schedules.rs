//! Two schedules of the password check pool forced step by step: a verdict
//! pushed and signalled within the pass that queued its check, the signal
//! consumed at that pass's end; and a verdict of a replaced table retried
//! while both workers hold checks of other sources and the queue is full.
use super::reconcile_schedules::{ALICE, alice, configure, turns_until, write_config_of};
use super::*;

/// The source of the CONNECT whose verdict is retried.
const SOURCE: std::net::IpAddr = std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 7, 2));

/// Waits until a verdict is on the lane and the worker's signal raised.
fn verdict_pushed(runtime: &Runtime<'_>) {
    let patience = Instant::now() + PATIENCE;
    while runtime.auth.pool_counts().0 == 0 || !runtime.wake.is_pending() {
        assert!(Instant::now() < patience, "no verdict came back");
        thread::sleep(Duration::from_millis(1));
    }
    thread::sleep(Duration::from_millis(20));
}

/// A pass of the served loop takes alice's CONNECT and queues its check;
/// the worker pushes the verdict and raises the coordinator's signal
/// before the pass ends, and the end of the pass consumes the signal
/// (`Runtime::served_end`), so no wait will be ended by it. The check's
/// waiting entry is written when its job is queued, so the next pass's
/// gate finds it waiting and reads the lane: the verdict is used in that
/// pass, with no other signal and the clock frozen.
#[test]
fn a_verdict_signalled_in_the_pass_that_queued_it_is_read_by_the_next_pass() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _client) = peer(runtime);
        runtime.turn_at(clock.now()).unwrap();
        // The take of that pass.
        runtime
            .wait_for_credentials(generation, alice(b"signalled", codec::Version::V5))
            .unwrap();
        verdict_pushed(runtime);
        assert!(
            runtime.served_end(false, true, clock.now()).is_none(),
            "the end of the pass did not consume the worker's signal"
        );
        assert!(!runtime.wake.is_pending());
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !runtime.auth.is_waiting(generation),
            "the next pass did not read the verdict on the lane"
        );
        assert!(
            runtime.peers[&generation].version.is_some(),
            "the decision was not used in the pass that read it"
        );
    });
}

/// A password-file line for `user` at `iterations`, with a digest no
/// password matches: a check of it costs `iterations` and refuses.
pub(super) fn costly_line(user: &str, iterations: u32) -> String {
    format!(
        "{user}:$7${iterations}$AAAAAAAAAAAAAAAA${}AA==",
        "A".repeat(84)
    )
}

/// Alice's check from `SOURCE` is hashed under the first table; a reload
/// keeps her line and adds one whose checks outlast the CONNECT budget, so
/// the queue holds the two jobs the workers' floor allows. Two checks of
/// that user from no source are taken by the workers and two more fill the
/// queue. The next read retries alice's verdict of the replaced table: the
/// queue refuses it, she waits for a place again, nothing is answered, and
/// her source's count is back to what it was before her CONNECT. A place
/// freed is hers: she is checked under the table in force and admitted.
#[test]
fn a_retry_that_finds_the_queue_full_waits_again_and_gives_back_its_sources_slot() {
    with_runtime(128, |runtime, directory| {
        let conf = write_config_of(directory, &[ALICE], None);
        configure(runtime, &conf);
        assert_eq!(runtime.auth.source_held(SOURCE), 0);
        let (generation, mut client) = peer(runtime);
        runtime.peers.get_mut(&generation).unwrap().source = Some((SOURCE, 0).into());
        runtime
            .wait_for_credentials(generation, alice(b"retried-full", codec::Version::V5))
            .unwrap();
        assert_eq!(runtime.auth.source_held(SOURCE), 1);
        verdict_pushed(runtime);
        // The reload: alice kept, and dave's checks cost four seconds each.
        let line = dave_costing(runtime, Duration::from_secs(4));
        let conf = write_config_of(directory, &[ALICE, line.as_str()], None);
        let (report, parsed) = crate::config::check_file(&conf).unwrap();
        let parsed = parsed.unwrap_or_else(|| panic!("{:?}", report.errors));
        runtime.auth.install(parsed.auth.clone());
        assert_eq!(runtime.auth.depth(), crate::auth::pool::WORKERS);
        let mut next = runtime.generation;
        let deadline = Instant::now() + Duration::from_secs(3600);
        let mut dave = |runtime: &mut Runtime<'_>| {
            next = next.checked_next().unwrap();
            let generation = next;
            let mut connect = alice(
                format!("dave-{}", next.get()).as_bytes(),
                codec::Version::V5,
            );
            connect.credentials.user_name = Some("dave".into());
            runtime
                .auth
                .submit(generation, 0, connect, None, deadline, &runtime.wake)
                .is_ok()
                .then_some(generation)
        };
        for _ in 0..crate::auth::pool::WORKERS {
            assert!(dave(runtime).is_some(), "a check for a worker was refused");
        }
        eventually("the workers did not take dave's checks", || {
            runtime.auth.queued_checks() == 0
        });
        let queued: Vec<_> = (0..runtime.auth.depth())
            .map(|_| dave(runtime).expect("a check for the queue was refused"))
            .collect();
        assert_eq!(runtime.auth.queued_checks(), runtime.auth.depth());
        runtime.drain_auth_results().unwrap();
        assert!(runtime.auth.is_waiting(generation) && !runtime.auth.in_pool(generation));
        assert_eq!(
            runtime.auth.source_held(SOURCE),
            0,
            "the retry refused by the full queue kept its source's slot"
        );
        client.set_nonblocking(true).unwrap();
        let read = client.read(&mut [0; 8]).map_err(|e| e.kind());
        assert_eq!(read, Err(std::io::ErrorKind::WouldBlock), "answered");
        client.set_nonblocking(false).unwrap();
        runtime.auth.forget(queued[0]);
        runtime.turn_at(Instant::now()).unwrap();
        assert!(runtime.auth.in_pool(generation));
        assert_eq!(runtime.auth.source_held(SOURCE), 1);
        // The other checks of dave stop when their connections go.
        for n in 0..next.get() - generation.get() {
            let dave = ConnectionGeneration::new(generation.get() + 1 + n);
            runtime.auth.forget(dave);
        }
        turns_until(runtime, Instant::now, |r| {
            !r.auth.is_waiting(generation) && r.session_requests.is_empty()
        });
        let frame = try_read_frame(&mut client).map(|(first, body)| (first, body.get(1).copied()));
        assert_eq!(frame.map_err(|e| e.kind()), Ok((0x20, Some(0))));
    });
}

/// Installs the listener settings of `lines` as a reload does: a new table
/// generation, the queue depth recomputed.
pub(super) fn reinstall(runtime: &mut Runtime<'_>, directory: &Path, lines: &[&str]) {
    let conf = write_config_of(directory, lines, None);
    let (report, parsed) = crate::config::check_file(&conf).unwrap();
    let parsed = parsed.unwrap_or_else(|| panic!("{:?}", report.errors));
    runtime.auth.install(parsed.auth.clone());
}

/// A line for dave whose check costs `cost` at the calibrated cost of an
/// iteration, within the ceiling a password file may hold.
pub(super) fn dave_costing(runtime: &Runtime<'_>, cost: Duration) -> String {
    let per_iteration = runtime.auth.per_iteration().max(Duration::from_nanos(1));
    costly_line(
        "dave",
        u32::try_from(cost.as_nanos() / per_iteration.as_nanos())
            .unwrap_or(u32::MAX)
            .min(crate::auth::passwd::MAX_ITERATIONS),
    )
}

/// Queues `count` checks of dave from no source; whether each was queued.
pub(super) fn queue_dave(runtime: &mut Runtime<'_>, count: usize) -> Vec<bool> {
    let deadline = Instant::now() + Duration::from_secs(3600);
    (0..count)
        .map(|_| {
            runtime.generation = runtime.generation.checked_next().unwrap();
            let generation = runtime.generation;
            let mut connect = alice(
                format!("dave-{}", generation.get()).as_bytes(),
                codec::Version::V5,
            );
            connect.credentials.user_name = Some("dave".into());
            runtime
                .auth
                .submit(generation, 0, connect, None, deadline, &runtime.wake)
                .is_ok()
        })
        .collect()
}

/// A's verdict of the first table is on the lane; a reload keeps alice and
/// adds dave, whose checks outlast the budget, so the queue holds the
/// workers' floor of two jobs; both workers take a check of dave; B's and
/// C's checks fill the queue. B's CONNECT reaches its deadline
/// (`AuthState::expire`, as `Runtime::peer_deadline_check` calls it): its
/// job is cancelled but keeps its place. A's verdict is then retried with
/// both places taken, one by B's cancelled job: the cancelled job gives
/// its place up, and A is queued again, not answered busy.
#[test]
fn a_retry_takes_the_place_of_a_cancelled_job_in_a_full_queue() {
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let (a, mut a_client) = peer(runtime);
        runtime
            .wait_for_credentials(a, alice(b"retried-a", codec::Version::V5))
            .unwrap();
        verdict_pushed(runtime);
        let line = dave_costing(runtime, Duration::from_secs(4));
        reinstall(runtime, directory, &[ALICE, line.as_str()]);
        assert_eq!(runtime.auth.depth(), crate::auth::pool::WORKERS);
        assert_eq!(
            queue_dave(runtime, crate::auth::pool::WORKERS),
            [true, true]
        );
        eventually("the workers did not take dave's checks", || {
            runtime.auth.queued_checks() == 0
        });
        let (b, _b_client) = peer(runtime);
        runtime
            .wait_for_credentials(b, alice(b"expired-b", codec::Version::V5))
            .unwrap();
        let (c, _c_client) = peer(runtime);
        runtime
            .wait_for_credentials(c, alice(b"queued-c", codec::Version::V5))
            .unwrap();
        assert!(runtime.auth.is_waiting(b) && runtime.auth.is_waiting(c));
        assert_eq!(
            runtime.auth.queued_checks(),
            runtime.auth.depth(),
            "the queue is not full"
        );
        assert!(runtime.auth.expire(b).is_some());
        runtime.drain_auth_results().unwrap();
        a_client.set_nonblocking(true).unwrap();
        let mut answer = [0u8; 8];
        let read = a_client.read(&mut answer);
        assert!(
            runtime.auth.is_waiting(a),
            "A was not queued again: {:?}",
            read.map(|n| answer[..n].to_vec())
        );
        assert!(
            matches!(read, Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "A was answered: {read:?}"
        );
        assert!(runtime.auth.is_waiting(c));
    });
}

/// The hang guard of the served cases: never a bound on how soon a step
/// comes, only on how long a test waits for one.
const HANG_GUARD: Duration = Duration::from_secs(60);

/// Waits, with the hang guard only, until `done` holds.
fn eventually(what: &str, done: impl Fn() -> bool) {
    let guard = Instant::now() + HANG_GUARD;
    while !done() {
        assert!(Instant::now() < guard, "{what}");
        thread::sleep(Duration::from_millis(2));
    }
}

/// Alice's CONNECT taken with the workers held (a test hook): her job
/// stays queued and no verdict can come. The pool is started first by a
/// check of a connection that does not exist, whose verdict is read.
pub(super) fn taken_with_workers_held(
    runtime: &mut Runtime<'_>,
    directory: &Path,
) -> (ConnectionGeneration, TcpStream) {
    configure(runtime, &write_config_of(directory, &[ALICE], None));
    runtime.generation = runtime.generation.checked_next().unwrap();
    let starter = runtime.generation;
    let far = Instant::now() + Duration::from_secs(3600);
    assert!(
        runtime
            .auth
            .submit(
                starter,
                0,
                alice(b"starter", codec::Version::V5),
                None,
                far,
                &runtime.wake
            )
            .is_ok()
    );
    eventually("the starting check was not answered", || {
        runtime.auth.pool_counts().0 == 1 && runtime.wake.is_pending()
    });
    runtime.auth.allow_checks(Some(0));
    let guard = Instant::now() + HANG_GUARD;
    while runtime.auth.settle().unwrap().is_empty() {
        assert!(Instant::now() < guard, "the starting verdict was not read");
        thread::sleep(Duration::from_millis(2));
    }
    let _ = runtime.wake.take_pending();
    let (generation, client) = accepted_peer(runtime);
    runtime
        .wait_for_credentials(generation, alice(b"dropped", codec::Version::V5))
        .unwrap();
    assert!(
        runtime.auth.is_waiting(generation),
        "alice's check was not queued"
    );
    (generation, client)
}

/// Whether nothing has ended the connection yet. The pass that answers it busy
/// may also find its transport ended, and then takes it out of the table.
fn still_waits(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_some_and(|peer| peer.closing().is_none())
}

/// Alice's client reads Server busy, then the end of the connection.
fn answered_busy_then_closed(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
    mode: &str,
) {
    let frame = try_read_frame(client).map(|(first, body)| (first, body.get(1).copied()));
    assert_eq!(
        frame.map_err(|e| e.kind()),
        Ok((0x20, Some(0x89))),
        "{mode}: alice was not answered busy"
    );
    assert!(
        !runtime.auth.is_waiting(generation),
        "{mode}: her check is pending"
    );
    turns_until(runtime, crate::mono::now, |r| {
        !r.peers.contains_key(&generation)
    });
    let mut byte = [0u8; 1];
    assert!(
        matches!(client.read(&mut byte), Ok(0) | Err(_)),
        "{mode}: the connection was not closed after its answer"
    );
}

/// `mut-late-drop-no-budget`, the threaded loop: alice's CONNECT is taken
/// with the workers held. The served loop's passes and waits run on a
/// frozen clock. At the first wait the loop decides, the test lets real
/// time pass her job's deadline and releases the workers: one takes her
/// job and drops it unhashed as late, sending nothing. The wait then ends
/// as its timer would, the clock moved to its bound, provided no signal
/// came. No verdict and no signal come: the CONNECT deadline in the
/// wait's bound alone brings the coordinator back, and alice is answered
/// busy and closed. A wait with no bound would sleep for ever.
#[test]
fn a_check_dropped_unhashed_is_ended_by_the_wait_bound_alone() {
    with_runtime(128, |runtime, directory| {
        let uncapped = UNCAPPED_IDLE.with(|u| u.replace(true));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = taken_with_workers_held(runtime, directory);
        let taken = clock.now();
        let mut waits = 0;
        while still_waits(runtime, generation) {
            assert!(waits < 64, "{waits} waits and alice is still waiting");
            let now = clock.now();
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let Some(end) = runtime.served_end(idle, true, now) else {
                continue;
            };
            let Some(until) = end.wait_until() else {
                continue;
            };
            let until = until
                .unwrap_or_else(|| panic!("a wait with no bound, alice waiting {:?}", now - taken));
            waits += 1;
            if runtime.auth.pool_counts().1 == 0 {
                // Her job's deadline, on the workers' (real) clock.
                while Instant::now() <= taken + CONNECT_DEADLINE {
                    thread::sleep(Duration::from_millis(5));
                }
                runtime.auth.allow_checks(None);
                eventually("the workers did not drop alice's job", || {
                    runtime.auth.pool_counts().1 > 0
                });
            }
            if runtime.wake.is_pending() {
                continue;
            }
            clock.advance(
                until
                    .saturating_duration_since(now)
                    .max(Duration::from_nanos(1)),
            );
        }
        UNCAPPED_IDLE.with(|u| u.set(uncapped));
        assert!(
            clock.now() > taken + CONNECT_DEADLINE,
            "alice ended {:?} after the take, before her budget",
            clock.now() - taken
        );
        assert_eq!(
            runtime.auth.pool_counts(),
            (1, 1),
            "alice's job was not dropped unhashed (the one hash is the starting check)"
        );
        answered_busy_then_closed(runtime, generation, &mut client, "threaded");
    });
}

/// `mut-late-drop-no-budget`, the single-owner loop: the same take, the
/// coordinator served as that loop serves it, its waits polls of its own
/// reactor. It cannot run on the frozen clock: the single-owner wait
/// reads the real instant (`start::owner_wait`), so its passes and waits
/// run on the real clock. Nothing signals: the poll ends at the CONNECT
/// deadline its bound carries, not before it, and alice is answered busy
/// and closed. Her job, cancelled and late, is dropped unhashed once the
/// workers are released. The only ceiling is the hang guard.
#[test]
fn a_check_dropped_unhashed_is_ended_by_the_owner_wait_bound_alone() {
    with_runtime(128, |runtime, directory| {
        let uncapped = UNCAPPED_IDLE.with(|u| u.replace(true));
        let pool = crate::net::reactor::Reactors::inline_for_test();
        let (generation, mut client) = taken_with_workers_held(runtime, directory);
        let taken = Instant::now();
        let guard = taken + HANG_GUARD;
        while still_waits(runtime, generation) {
            let now = Instant::now();
            assert!(
                now < guard,
                "alice is still waiting after {:?}",
                now - taken
            );
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            if runtime.pass_runnable(idle, true).is_some() {
                continue;
            }
            let until = super::super::start::owner_wait(runtime, false, false)
                .unwrap_or_else(|| panic!("a wait with no bound, alice waiting {:?}", now - taken));
            let _ = crate::wake::take_owner_signal();
            pool.pass(until.min(guard).saturating_duration_since(Instant::now()));
            assert!(!crate::wake::take_owner_signal(), "a signal ended the wait");
        }
        UNCAPPED_IDLE.with(|u| u.set(uncapped));
        let ended = Instant::now() - taken;
        assert!(
            ended >= CONNECT_DEADLINE,
            "alice ended {ended:?} after the take, before her budget"
        );
        answered_busy_then_closed(runtime, generation, &mut client, "single-owner");
        runtime.auth.allow_checks(None);
        eventually("alice's job was not dropped", || {
            runtime.auth.pool_counts().1 > 0
        });
        assert_eq!(runtime.auth.pool_counts().0, 1, "alice's check was hashed");
    });
}

/// More cheap checks than the verdict lane holds are queued with no read:
/// the lane fills and both workers wait to push their next verdict. The
/// drain that follows pops verdicts one at a time until the lane is empty;
/// after its first pop it pauses (a test seam) until a worker has pushed
/// into the place freed, so the drain reads more verdicts than the lane
/// holds. The pause waits for a hash past the lane and the two verdicts
/// the workers hold, a count fixed before the drain starts: a count read
/// after the pop could already include the push and the next hash, and
/// the pause would wait for a push that cannot come. The drain ends, and
/// over the drains every CONNECT is decided exactly once, on its own
/// verdict.
#[test]
fn a_lane_refilled_during_its_drain_yields_every_verdict_once() {
    with_runtime(128, |runtime, directory| {
        let line = super::check_pool_shutdown::cheap_line("alice", "alice-pw");
        configure(runtime, &write_config_of(directory, &[line.as_str()], None));
        let capacity = crate::auth::pool::MAX_DEPTH + crate::auth::pool::WORKERS;
        let deadline = Instant::now() + Duration::from_secs(3600);
        let mut queued = std::collections::HashSet::new();
        let patience = Instant::now() + PATIENCE;
        while runtime.auth.pool_counts().0 <= capacity as u64 || queued.len() < capacity + 512 {
            assert!(Instant::now() < patience, "{} queued", queued.len());
            runtime.generation = runtime.generation.checked_next().unwrap();
            let generation = runtime.generation;
            let connect = alice(
                format!("c{}", generation.get()).as_bytes(),
                codec::Version::V5,
            );
            // Past a full queue a CONNECT would wait for the drain.
            if runtime.auth.queued_checks() < runtime.auth.depth()
                && runtime
                    .auth
                    .submit(generation, 0, connect, None, deadline, &runtime.wake)
                    .is_ok()
            {
                queued.insert(generation);
            } else {
                thread::sleep(Duration::from_micros(200));
            }
        }
        // The lane is full and each worker holds a verdict it waits to
        // push: nothing changes until a pop. The first drain then pauses
        // after its first pop until a worker has pushed into the place
        // freed: a worker hashes its next job only once its send has
        // returned, so one hash past the two the workers hold shows it.
        let hashed = runtime.auth.hashed_probe();
        let held = (capacity + crate::auth::pool::WORKERS) as u64;
        eventually("the workers did not both wait to push", || hashed() == held);
        crate::auth::gate::AFTER_VERDICT_POP.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move |popped| {
                if popped == 1 {
                    eventually("no worker pushed into the place freed", || hashed() > held);
                }
            }));
        });
        let mut decided = std::collections::HashSet::new();
        let mut batches = Vec::new();
        let patience = Instant::now() + PATIENCE;
        while decided.len() < queued.len() {
            assert!(
                Instant::now() < patience,
                "{} of {} decided over the batches {batches:?}",
                decided.len(),
                queued.len()
            );
            let settled = runtime.auth.settle().unwrap();
            crate::auth::gate::AFTER_VERDICT_POP.with(|seam| seam.borrow_mut().take());
            batches.push(settled.len());
            for verdict in settled {
                match verdict {
                    crate::auth::gate::Settled::Decided(generation, _, decision) => {
                        assert!(matches!(decision, crate::auth::gate::Decision::Admit(_)));
                        assert!(queued.contains(&generation), "{generation:?} not queued");
                        assert!(decided.insert(generation), "{generation:?} decided twice");
                    }
                    crate::auth::gate::Settled::Retry(generation) => {
                        panic!("{generation:?} retried without a reload")
                    }
                    crate::auth::gate::Settled::Busy(generation, _) => {
                        panic!("{generation:?} not checked")
                    }
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            batches[0] > capacity,
            "the first drain took {} verdicts: the lane was not refilled during it",
            batches[0]
        );
        assert_eq!(runtime.auth.pool_counts().0, queued.len() as u64);
    });
}

/// A verdict of a replaced table on the lane when the turn past the
/// CONNECT's budget begins is not checked again: the turn expires its
/// waiting entry before it reads the lane, no second job is queued for it,
/// its source's slot is given back, and it is answered busy as a check
/// unended at its deadline (stage `check_deadline`).
#[test]
fn a_stale_verdict_read_past_the_budget_is_not_checked_again() {
    use super::reconcile_schedules::journal_of;
    with_runtime(128, |runtime, directory| {
        configure(runtime, &write_config_of(directory, &[ALICE], None));
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, mut client) = peer(runtime);
        runtime.peers.get_mut(&generation).unwrap().source = Some((SOURCE, 0).into());
        runtime
            .wait_for_credentials(generation, alice(b"stale-late", codec::Version::V5))
            .unwrap();
        verdict_pushed(runtime);
        // A reload replaces the table: the verdict on the lane is stale.
        reinstall(runtime, directory, &[ALICE]);
        // Past the instant the deadline sweep judges it at.
        let at = runtime.peers[&generation]
            .connect_at(runtime.started, runtime.limits.settings.bounds.connect)
            .expect("a CONNECT deadline");
        clock.advance(at + Duration::from_nanos(1) - clock.now());
        let queued_before = runtime.auth.queued_checks();
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !runtime.auth.is_waiting(generation),
            "the stale verdict past the budget was checked again"
        );
        assert_eq!(
            runtime.auth.queued_checks(),
            queued_before,
            "a second job was queued"
        );
        assert_eq!(
            runtime.auth.source_held(SOURCE),
            0,
            "the source's slot was kept"
        );
        turns_until(
            runtime,
            || clock.now(),
            |r| !r.peers.contains_key(&generation),
        );
        let frame = try_read_frame(&mut client).map(|(first, body)| (first, body.get(1).copied()));
        assert_eq!(frame.map_err(|e| e.kind()), Ok((0x20, Some(0x89))));
        let key = generation.get().to_string();
        let busy: Vec<_> = journal_of(directory, "connect_busy")
            .into_iter()
            .filter(|r| r["connection"].as_str() == Some(key.as_str()))
            .collect();
        assert_eq!(busy.len(), 1, "{busy:?}");
        assert_eq!(busy[0]["details"]["stage"], "check_deadline");
    });
}
