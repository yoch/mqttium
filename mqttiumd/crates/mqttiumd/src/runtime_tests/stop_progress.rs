//! The stop goes on as long as it advances, phase by phase, and gives up a
//! phase that no longer does (`runtime::stop`).
use super::settled_wait::with_settling_store_in;
use super::*;
use crate::delivery_shard::ShardTest;

const HELD: SessionExpiry = SessionExpiry::After(600);

/// Opens a session of `expiry` for `client` and returns its connection.
fn open(runtime: &mut Runtime<'_>, client: &str, expiry: SessionExpiry) -> TcpStream {
    let (generation, mut stream) = peer(runtime);
    let mut connect = connect_packet(client.as_bytes());
    connect.expiry = expiry;
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(served_frame(runtime, &mut stream).0, 0x20);
    stream
}

/// The code a stop ended with.
fn code(stopped: Result<(), Failure>) -> Result<(), &'static str> {
    stopped.map_err(|failure| failure.code)
}

/// The writer commits one group a second, of twelve ends at most: the stop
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
            let clients: Vec<_> = (0..16)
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
            assert_eq!(store.sessions.len(), 16);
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
/// never expires; the instant a finite expiry counts from, and it alone.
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
            assert_eq!((store().sessions.len(), detached), (16, 1));
            let completed: Vec<_> = journal_rows(directory)
                .into_iter()
                .filter(|row| row["kind"] == "session_shutdown_completed")
                .map(|row| row["details"]["persistent_sessions"].clone())
                .collect();
            assert_eq!(completed, [2], "those that outlive the stop");
        },
    );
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
        let mut stop = StopWait::for_test(&runtime.events, BOUND);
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
