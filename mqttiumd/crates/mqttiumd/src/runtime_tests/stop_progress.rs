//! The stop goes on as long as it advances, phase by phase, and gives up a
//! phase that no longer does (`runtime::stop`).
use super::lifecycle_batch::{detach_expiring_sessions, make_due, sample};
use super::settled_wait::with_settling_store_in;
use super::*;
use crate::delivery_shard::ShardTest;
use crate::session_time::testing::FakeClock;

const HELD: SessionExpiry = SessionExpiry::After(600);
/// The topic of the Wills of `will_connect`.
const WILL: &[u8] = b"atelier/sensor/status";

/// Opens the session `connect` asks for and returns its connection.
fn opened(runtime: &mut Runtime<'_>, connect: codec::Connect) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut stream) = peer(runtime);
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(served_frame(runtime, &mut stream).0, 0x20);
    (generation, stream)
}

/// A session of `expiry` for `client`, without a Will.
fn open(runtime: &mut Runtime<'_>, client: &str, expiry: SessionExpiry) -> TcpStream {
    let connect = codec::Connect {
        expiry,
        ..connect_packet(client.as_bytes())
    };
    opened(runtime, connect).1
}

/// The same with a Will, and the connection's generation.
fn open_with_will(
    runtime: &mut Runtime<'_>,
    client: &str,
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    opened(runtime, will_connect(client.as_bytes(), expiry))
}

/// The code a stop ended with.
fn code(stopped: Result<(), Failure>) -> Result<(), &'static str> {
    stopped.map_err(|failure| failure.code)
}

/// The writer commits one group a second, of twenty-four ends at most: the stop
/// lasts several, longer than its bound, and is complete, because each group
/// is a step.
#[test]
fn a_stop_waits_for_ends_that_are_committed_slowly() {
    const BOUND: Duration = Duration::from_millis(2_500);
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            runtime.limits.closing_inputs *= 4;
            let clients: Vec<_> = (0..32)
                .map(|n| open(runtime, &format!("kept-{n:02}"), HELD))
                .collect();
            gate.close();
            let ended = AtomicBool::new(false);
            let (stopped, took) = thread::scope(|scope| {
                scope.spawn(|| {
                    while !ended.load(Ordering::Relaxed) {
                        thread::sleep(Duration::from_secs(1));
                        gate.grant();
                    }
                });
                let started = Instant::now();
                let stopped = runtime.shutdown_within(BOUND);
                ended.store(true, Ordering::Relaxed);
                (stopped, started.elapsed())
            });
            gate.free();
            assert_eq!(code(stopped), Ok(()));
            assert!(took > BOUND, "no longer than its bound: {took:?}");
            drop(clients);
            let store =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            assert_eq!(store.sessions.len(), 32);
            assert!(store.sessions.values().all(|held| held.detached.is_some()));
        },
    );
}

/// A store that refuses every end keeps the coordinator busy, which asks
/// again for ever: its own count of progress moves, and is not the stop's.
#[test]
fn a_store_that_refuses_every_end_holds_the_stop_for_its_bound() {
    const BOUND: Duration = Duration::from_millis(1_500);
    with_settling_store_in(
        Limits::BOUNDED,
        crate::writer::StorageMode::Durable,
        128,
        |runtime, _, _| {
            let _client = open(runtime, "refused", HELD);
            runtime.writer.direct_mut().refuse_writes(true);
            let (moved, started) = (runtime.progress, Instant::now());
            let stopped = runtime.shutdown_within(BOUND);
            let took = started.elapsed();
            runtime.writer.direct_mut().refuse_writes(false);
            assert_eq!(code(stopped), Err("shutdown_incomplete"));
            assert!(
                runtime.progress > moved + 2,
                "the coordinator did not ask again: {}",
                runtime.progress - moved
            );
            assert!(
                took >= BOUND && took < 2 * BOUND,
                "given up after {took:?}, not at {BOUND:?}"
            );
        },
    );
}

/// A stop commits only what the next start could not find out by itself:
/// not the ends of sessions of zero expiry, nor anything of a session that
/// never expires, their Wills included; the instant a finite expiry counts
/// from, and it alone.
#[test]
fn a_stop_commits_no_end_the_next_start_finds_by_itself() {
    with_settling_store_in(
        Limits::BOUNDED,
        crate::writer::StorageMode::Durable,
        128,
        |runtime, _, directory| {
            let mut clients: Vec<_> = (0..14)
                .map(|n| {
                    let client = format!("zero-{n:02}");
                    open(runtime, &client, SessionExpiry::OnDisconnect)
                })
                .collect();
            clients.push(open(runtime, "never", SessionExpiry::Never));
            clients.push(open(runtime, "finite", HELD));
            for expiry in [SessionExpiry::OnDisconnect, SessionExpiry::Never] {
                clients.push(open_with_will(runtime, &format!("will-{expiry:?}"), expiry).1);
            }
            let store = || {
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap()
            };
            let before = store().revision;
            runtime.shutdown_within(PATIENCE).unwrap();
            assert_eq!(store().revision - before, 1, "one commit");
            drop(clients);
            let detached = store()
                .sessions
                .values()
                .filter(|held| held.detached.is_some())
                .count();
            assert_eq!((store().sessions.len(), detached), (18, 1));
            let completed: Vec<_> = journal_rows(directory)
                .into_iter()
                .filter(|row| row["kind"] == "session_shutdown_completed")
                .map(|row| row["details"]["persistent_sessions"].clone())
                .collect();
            assert_eq!(completed, [3], "those that outlive the stop");
        },
    );
}

/// The same of the ends that wait when the stop begins, of clients gone
/// before it: what is committed is the instant a finite expiry counts from,
/// the end of a finite expiry its client lowered to zero, and the Will its
/// client discarded, none of which the store knows of (here `lowered` and
/// `discarded-`).
///
/// What may wait for an end, and what becomes of it when the end goes:
/// - a CONNECT of the same client, a take-over included: the stop closes
///   that one too before it can open anything (here `zero-awaited`);
/// - an open or an expiry of the same session, parked behind the end in the
///   queue: only that CONNECT's, or one of a session with no end waiting;
/// - the queue's counts and the bound on closes, and the stop's own count of
///   what is left: here, by a stop that ends, each count checked at each
///   turn against what it counts.
///
/// The expiries already due are committed (here `due-`). The next start
/// would find them only where it recognises the clock: elsewhere it goes on
/// from the last instant committed, and they would live again meanwhile.
#[test]
fn a_stop_leaves_the_next_start_the_ends_that_waited_before_it() {
    const ENDED: usize = 48;
    const DUE: usize = 20;
    let clock = Arc::new(FakeClock::new(sample(0)));
    with_runtime_clock(128, clock.clone(), |runtime, directory| {
        // The ends that wait here are more than the close credit of a
        // broker of sixteen connections.
        runtime.limits.closing_inputs *= 4;
        detach_expiring_sessions(runtime, DUE);
        let mut clients: Vec<_> = (0..ENDED)
            .map(|n| {
                let client = format!("zero-{n:02}");
                open(runtime, &client, SessionExpiry::OnDisconnect)
            })
            .collect();
        clients.push(open(runtime, "zero-awaited", SessionExpiry::OnDisconnect));
        clients.push(open(runtime, "finite", HELD));
        clients.push(open(runtime, "lowered", HELD));
        let lowered = *runtime.peers.keys().max().unwrap();
        let now = runtime.session_now().unwrap();
        let disconnect = |runtime: &mut Runtime<'_>, generation, expiry, will| {
            let facts = Some((expiry, will, now));
            runtime
                .latch_close_facts(generation, "client_disconnect", facts)
                .unwrap();
        };
        disconnect(runtime, lowered, Some(SessionExpiry::OnDisconnect), None);
        for expiry in [SessionExpiry::OnDisconnect, SessionExpiry::Never] {
            let client = format!("discarded-{expiry:?}");
            let (generation, stream) = open_with_will(runtime, &client, expiry);
            disconnect(runtime, generation, None, Some(false));
            clients.push(stream);
        }
        let connected: Vec<_> = runtime.peers.keys().copied().collect();
        let (successor, stream) = peer(runtime);
        clients.push(stream);
        for generation in connected {
            runtime.close(generation, "test_lost").unwrap();
        }
        runtime
            .connect(successor, connect_packet(b"zero-awaited"))
            .unwrap();
        make_due(runtime, &clock, DUE);
        assert!(!runtime.session_requests.is_empty(), "a CONNECT waits");
        // The first ends are with the writer already: they stay committed.
        let waiting = runtime.lifecycle.closes_waiting();
        assert!((6..=ENDED + 5).contains(&waiting), "{waiting} ends wait");
        runtime.shutdown_within(PATIENCE).unwrap();
        assert!(runtime.lifecycle.is_empty());
        assert_eq!(runtime.lifecycle.closes_waiting(), 0);
        drop(clients);
        let store =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        let held = |prefix: &[u8]| {
            let named = store.sessions.values();
            named
                .filter(|held| held.client_id.starts_with(prefix))
                .count()
        };
        // All but `finite`, `lowered` and the two of `discarded-`.
        assert_eq!(held(b"zero-"), waiting - 4, "left to the next start");
        let ended = [b"due-".as_slice(), b"lowered", b"discarded-OnDisconnect"];
        assert_eq!(ended.map(held), [0, 0, 0], "ended by the stop");
        assert_eq!(held(b"discarded-Never"), 1);
        assert_eq!(store.wills.len(), 0, "a discarded Will is left");
        let finite = store
            .sessions
            .values()
            .find(|held| held.client_id == b"finite");
        assert!(
            finite.unwrap().detached.is_some(),
            "its instant is committed"
        );
    });
}

/// A stop publishes no Will. Those of the sessions it leaves are armed,
/// those of clients gone before it are pending; the next start publishes
/// all of them. Published one by one here, a commit a second, they would
/// outlast the bound.
#[test]
fn a_stop_leaves_the_wills_to_the_next_start() {
    const BOUND: Duration = Duration::from_millis(2_500);
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, directory| {
            let clients: Vec<_> = (0..6)
                .map(|n| open_with_will(runtime, &format!("will-{n}"), SessionExpiry::OnDisconnect))
                .collect();
            gate.close();
            // Their ends are at the writer when the stop begins.
            for (generation, _) in &clients[..3] {
                runtime.close(*generation, "test_lost").unwrap();
            }
            until(runtime, |r| r.lifecycle.is_empty());
            let ended = AtomicBool::new(false);
            let stopped = thread::scope(|scope| {
                scope.spawn(|| {
                    while !ended.load(Ordering::Relaxed) {
                        thread::sleep(Duration::from_secs(1));
                        gate.grant();
                    }
                });
                let stopped = runtime.shutdown_within(BOUND);
                ended.store(true, Ordering::Relaxed);
                stopped
            });
            gate.free();
            assert_eq!(code(stopped), Ok(()));
            drop(clients);
            let store =
                mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite"))
                    .unwrap();
            assert_eq!((store.sessions.len(), store.wills.len()), (3, 6));
        },
    );
}

/// A stop comes while the read of a Will is with the writer, beside the end
/// of another session. What it finds is dropped: the Will stays owed, and
/// the next start publishes it, once.
#[test]
fn a_stop_during_the_read_of_a_will_leaves_it_to_the_next_start() {
    let directory = Directory::new();
    let gate = Arc::new(TurnGate::default());
    let watcher = || codec::Connect {
        expiry: HELD,
        ..connect_packet(b"watcher")
    };
    let store =
        || mqttiumd_store_sqlite::SqliteStore::inspect(&directory.0.join("store.sqlite")).unwrap();
    let run = |test: &mut dyn FnMut(&mut Runtime<'_>)| {
        let writer = TestWriter::DurableGated(Arc::clone(&gate));
        with_runtime_at(
            &directory.0,
            128,
            128,
            writer,
            Hooks::default(),
            |runtime, _| test(runtime),
        );
    };
    run(&mut |runtime| {
        let (generation, mut receiving) = opened(runtime, watcher());
        let mut subscribe = vec![0, 1, 0, 0, WILL.len() as u8];
        subscribe.extend_from_slice(WILL);
        subscribe.push(1);
        runtime.packet(generation, 0x82, subscribe).unwrap();
        assert_eq!(served_frame(runtime, &mut receiving).0, 0x90);
        let (dying, _lost) = open_with_will(runtime, "dying", SessionExpiry::OnDisconnect);
        let leaving = codec::Connect {
            expiry: SessionExpiry::OnDisconnect,
            ..connect_packet(b"leaving")
        };
        let (leaving, _left) = opened(runtime, leaving);
        gate.close();
        runtime.close(dying, "test_lost").unwrap();
        until(runtime, |r| r.lifecycle.is_empty());
        gate.grant();
        // The end is committed. The writer takes nothing more: neither the
        // read that follows nor the end of the other session.
        until(runtime, |r| r.owner.will_status().reading);
        runtime.close(leaving, "test_lost").unwrap();
        until(runtime, |r| {
            r.lifecycle.is_empty() && r.owner.lifecycle_dispatch().is_some()
        });
        assert!(runtime.owner.will_status().reading);
        gate.free();
        assert_eq!(code(runtime.shutdown_within(PATIENCE)), Ok(()));
        let left = store();
        assert_eq!((left.wills.len(), left.publications.len()), (1, 0));
    });
    run(&mut |runtime| {
        let (_, mut receiving) = opened(runtime, watcher());
        let (first, body) = served_frame(runtime, &mut receiving);
        assert_eq!(first >> 4, 3, "the Will");
        assert_eq!(&body[2..2 + WILL.len()], WILL);
        until(runtime, |r| !r.owner.will_discovery_owed());
        let left = store();
        assert_eq!((left.wills.len(), left.publications.len()), (0, 1));
    });
}

/// A Will no store took before the stop is tried again ten seconds later:
/// the stop does not wait for that, since it publishes none.
#[test]
fn a_stop_does_not_wait_for_a_will_to_be_tried_again() {
    use super::will_fanout_reconnect::{LIMIT, deferred_will};
    ADMISSION_TARGETS.with(|targets| targets.set(Some(LIMIT)));
    with_runtime(128, |runtime, directory| {
        let destinations = deferred_will(runtime);
        assert!(!runtime.timers.is_empty(), "no retry was armed");
        let started = Instant::now();
        assert_eq!(code(runtime.shutdown_within(PATIENCE)), Ok(()));
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(8),
            "waited for a retry: {took:?}"
        );
        drop(destinations);
        let store =
            mqttiumd_store_sqlite::SqliteStore::inspect(&directory.join("store.sqlite")).unwrap();
        assert_eq!(store.wills.len(), 1);
    });
    ADMISSION_TARGETS.with(|targets| targets.set(None));
}

/// Two shards held for good are waited for together: they cost one bound,
/// and the first one given up is no step of the second.
#[test]
fn two_stuck_shards_cost_one_bound() {
    const BOUND: Duration = Duration::from_millis(1_500);
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::new(2).unwrap()),
        Hooks::default(),
        |runtime, _| {
            let mut shards = runtime.take_shards().unwrap();
            let held = [0, 1].map(|shard| {
                let (open, gate) = std::sync::mpsc::channel::<()>();
                shards.send_for_test(shard, ShardTest::Pause(gate));
                open
            });
            let started = Instant::now();
            let stopped = shards.shutdown(BOUND);
            let took = started.elapsed();
            drop(held);
            assert_eq!(code(stopped), Err("shard_shutdown_deadline"));
            assert!(took >= BOUND && took < 2 * BOUND, "{took:?}");
        },
    );
}

/// How long the writer's phase waits for a writer that completes nothing.
fn allowed_to_the_writer(stop: &mut StopWait) -> Duration {
    stop.enter(StopPhase::Writer);
    let started = Instant::now();
    while stop.goes_on(0, 1) {
        thread::sleep(Duration::from_millis(5));
    }
    started.elapsed()
}

/// The answer of a store that refuses an end is an answer: the phase is given
/// up, since nothing of it is done, but the store is not a stuck one, and the
/// writer's phase has its whole bound.
#[test]
fn a_store_that_refuses_every_end_is_not_a_stuck_one() {
    const BOUND: Duration = Duration::from_millis(2_500);
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            let _clients = [0, 1].map(|n| open(runtime, &format!("refused-{n}"), HELD));
            gate.refuses.store(true, Ordering::Release);
            let mut stop = runtime.stop_wait(BOUND);
            let stopped = runtime.shutdown_sessions(&mut stop);
            assert_eq!(code(stopped), Err("shutdown_incomplete"));
            let answers = stop.store_steps();
            gate.close();
            let took = allowed_to_the_writer(&mut stop);
            gate.refuses.store(false, Ordering::Release);
            gate.free();
            assert!(
                took >= BOUND,
                "taken for a stuck one after {answers} answers: {took:?}"
            );
        },
    );
}

/// A clients' phase given up while it waits for the store, even for the
/// one answer that is no command of a client: the store is stuck, and the
/// next phases do not wait another bound for it.
#[test]
fn a_store_that_does_not_answer_a_clock_checkpoint_costs_one_bound() {
    const BOUND: Duration = Duration::from_millis(2_500);
    let gate = Arc::new(TurnGate::default());
    with_runtime_layout(
        128,
        TestWriter::DurableGated(Arc::clone(&gate)),
        Hooks::default(),
        |runtime, _| {
            gate.close();
            runtime.clock_checkpoint = Some((sample(0), Instant::now()));
            let mut stop = runtime.stop_wait(BOUND);
            let stopped = runtime.shutdown_sessions(&mut stop);
            assert_eq!(code(stopped), Err("shutdown_incomplete"));
            let took = allowed_to_the_writer(&mut stop);
            runtime.clock_checkpoint = None;
            gate.free();
            assert!(took < BOUND, "another bound: {took:?}");
        },
    );
}

/// A clients' phase that ends on a failure leaves ends uncommitted as one
/// that is given up does: the stop is not clean.
#[test]
fn a_clients_phase_that_fails_leaves_no_clean_stop() {
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::MIN),
        Hooks::default(),
        |runtime, _| {
            let _client = open(runtime, "held", HELD);
            let shards = runtime.shards.as_mut().unwrap();
            shards.send_for_test(0, ShardTest::Panic);
            let mut stop = runtime.stop_wait(PATIENCE);
            let stopped = runtime.shutdown_sessions(&mut stop);
            assert_eq!(code(stopped), Err("delivery_shard_panicked"));
            assert!(!stop.is_clean());
            let shards = runtime.take_shards().unwrap();
            assert!(shards.shutdown(PATIENCE).is_err());
        },
    );
}

/// The files of `directory` other than its journal and `store.sqlite`'s own
/// sidecars: an image under way, or what one given up left.
fn images_under_way(directory: &Path) -> usize {
    std::fs::read_dir(directory)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".tmp")
        })
        .count()
}

/// The periodic image under way when the run is told to stop is given up at
/// its next step: the last image holds all it would, and more. The whole one
/// before it is untouched, so that a kill before the last image ends goes
/// back to it.
#[test]
fn a_stop_gives_up_the_periodic_image_under_way() {
    const SESSIONS: usize = 3_000;
    let directory = Directory::new();
    let path = directory.0.join("store.sqlite");
    let events = Events::open(&directory.0.join("events.jsonl")).unwrap();
    let interval = Duration::from_secs(1);
    let cancel = Arc::new(AtomicBool::new(false));
    let open = |path: &Path, cancel: &Arc<AtomicBool>| {
        DirectWriter::open(
            &mqttiumd_store_api::progress::Progress::default(),
            path.to_owned(),
            events.clone(),
            Hooks::default(),
            Arc::clone(cancel),
            None,
            false,
            crate::writer::StorageMode::Volatile {
                snapshot_interval: Some(interval),
            },
            crate::writer::limits(crate::writer::STORED_BYTES).into(),
            crate::session_time::ClockStart::DEFAULT,
        )
        .unwrap()
        .0
    };
    let saved = || {
        let rows = journal_rows(&directory.0);
        let kind = |kind: &str| rows.iter().filter(|row| row["kind"] == kind).count();
        (
            kind("volatile_snapshot_saved"),
            kind("volatile_snapshot_failed"),
        )
    };
    let sessions = || {
        let state = mqttiumd_store_sqlite::SqliteStore::inspect(&path).unwrap();
        state.sessions.len()
    };
    let create = |direct: &mut DirectWriter, range: std::ops::Range<usize>| {
        for n in range {
            direct
                .admin_for_test(mqttiumd_store_api::AdminCommand::CreateSession {
                    client_id: format!("session-{n:05}").into_bytes(),
                })
                .unwrap();
        }
    };
    let mut direct = open(&path, &cancel);
    create(&mut direct, 0..SESSIONS);
    direct.maybe_periodic_snapshot(Instant::now() + 2 * interval);
    assert_eq!((sessions(), saved()), (SESSIONS, (1, 0)));

    // The signal comes once the image has begun. One that ended before this
    // thread saw it is one more whole image: another is begun then.
    let (mut images, mut created) = (1, SESSIONS);
    let whole = loop {
        create(&mut direct, created..created + 1);
        created += 1;
        let whole = std::fs::read(&path).unwrap();
        cancel.store(false, Ordering::Relaxed);
        let watching = {
            let (directory, cancel) = (directory.0.clone(), Arc::clone(&cancel));
            thread::spawn(move || {
                let deadline = Instant::now() + PATIENCE;
                while images_under_way(&directory) == 0 && Instant::now() < deadline {
                    thread::yield_now();
                }
                cancel.store(true, Ordering::Relaxed);
            })
        };
        direct.maybe_periodic_snapshot(Instant::now() + 2 * interval);
        watching.join().unwrap();
        if saved() == (images, 0) {
            break whole;
        }
        images += 1;
        assert!(images < 8, "no image was given up: {:?}", saved());
    };
    assert_eq!(images_under_way(&directory.0), 0);
    assert_eq!(std::fs::read(&path).unwrap(), whole, "the last whole one");
    assert_eq!(sessions(), created - 1);

    // None starts from then on, however late it is.
    for late in 1..=3 {
        direct.maybe_periodic_snapshot(Instant::now() + 100 * late * interval);
    }
    assert_eq!((sessions(), saved()), (created - 1, (images, 0)));

    // A kill here leaves what the disk holds: the broker starts from it.
    let killed = directory.0.join("killed.sqlite");
    std::fs::copy(&path, &killed).unwrap();
    drop(open(&killed, &Arc::new(AtomicBool::new(false))));

    // Not killed, the stop ends with an image of everything.
    direct
        .finish(&mqttiumd_store_api::progress::Progress::default())
        .unwrap();
    assert_eq!((sessions(), saved()), (created, (images + 1, 0)));
}

fn journal_rows(directory: &Path) -> Vec<serde_json::Value> {
    journal_file_text(directory.join("events.jsonl"))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A shard whose lane holds messages that each take a while: each one that
/// leaves the lane is a step.
#[test]
fn a_stop_waits_for_a_shard_that_empties_its_lane() {
    const BOUND: Duration = Duration::from_millis(1_500);
    with_runtime_layout(
        128,
        TestWriter::Sharded(NonZeroUsize::MIN),
        Hooks::default(),
        |runtime, _| {
            let mut shards = runtime.take_shards().unwrap();
            let gates: Vec<_> = (0..6)
                .map(|_| {
                    let (open, gate) = std::sync::mpsc::channel::<()>();
                    shards.send_for_test(0, ShardTest::Pause(gate));
                    open
                })
                .collect();
            let releasing = thread::spawn(move || {
                for open in gates {
                    thread::sleep(BOUND / 3);
                    drop(open);
                }
            });
            let started = Instant::now();
            let stopped = shards.shutdown(BOUND);
            let took = started.elapsed();
            releasing.join().unwrap();
            assert_eq!(code(stopped), Ok(()));
            assert!(took > BOUND, "no longer than its bound: {took:?}");
        },
    );
}

/// Transports that end one after the other, each a step; one that never
/// ends is given up at the bound and said, with the code of its phase.
#[test]
fn a_stop_waits_for_transports_that_end_one_by_one() {
    const BOUND: Duration = Duration::from_millis(1_500);
    with_runtime(128, |runtime, directory| {
        let clients: Vec<_> = (0..6).map(|_| peer(runtime).1).collect();
        // Each one still open when the phase begins, the last for good.
        let mut transports = Vec::new();
        for (_, open) in std::mem::take(&mut runtime.peers) {
            transports.push(open.io.wire_pause());
            runtime.retiring.push(open.io);
        }
        let last = transports.pop().unwrap();
        let leaving = thread::spawn(move || {
            for transport in transports {
                thread::sleep(BOUND / 3);
                transport.close();
            }
        });
        let mut stop = runtime.stop_wait(BOUND);
        let started = Instant::now();
        let released = crate::runtime::start::release_at_stop(runtime, &mut stop);
        let took = started.elapsed();
        leaving.join().unwrap();
        assert_eq!(code(released), Err("socket_shutdown_deadline"));
        assert!(took > 2 * BOUND, "the last step came later: {took:?}");
        let incomplete: Vec<_> = journal_rows(directory)
            .into_iter()
            .filter(|row| row["kind"] == "shutdown_incomplete")
            .map(|row| row["details"].clone())
            .collect();
        assert_eq!(
            incomplete,
            [serde_json::json!({"code": "socket_deadline", "left": 1})]
        );
        last.close();
        drop(clients);
    });
}
