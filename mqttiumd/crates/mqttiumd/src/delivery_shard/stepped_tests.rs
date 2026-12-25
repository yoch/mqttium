//! Delivery shards and their writer driven one step at a time on the test
//! thread (`ShardPool::stepped`, `Writer::stepped`): registration, passes
//! and stops are explicit steps, and nothing here waits for an actor that
//! runs on this thread.
use super::*;
use crate::session_time::{SessionClock, SystemClock};
use crate::writer::{Hooks, StorageMode, Writer, WriterLoop, WriterTurn};
use mqttiumd_contract::effects::OwnerAuthority;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::AtomicU64;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A stepped writer on a durable SQLite store with two shard lanes, the
/// stepped pool of its two shards, and the writer's wait state.
struct Stepped {
    dir: PathBuf,
    /// Held so that the coordinator's lanes to the writer stay connected.
    _writer: Writer,
    writer_loop: WriterLoop,
    /// The last writer pass returned `Wait`: the next one runs on the
    /// return from that wait, which consumes a pending signal.
    writer_waiting: bool,
    pool: Rc<ShardPool>,
    shards: Vec<SteppedShard>,
}

/// What `ShardPool::stepped` returned, with the writer it was built on.
type Built = (
    PathBuf,
    Writer,
    WriterLoop,
    Result<(ShardPool, Vec<SteppedShard>), (SpawnFailure, Vec<SteppedShard>)>,
);

/// A booted stepped writer with two shard lanes and the stepped pool of
/// its two shards.
fn build(name: &str) -> Built {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-stepped-shards-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let events = Events::open(&dir.join("events.jsonl")).unwrap();
    let clock: Arc<dyn SessionClock> = Arc::new(SystemClock::new().unwrap());
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = Writer::stepped(
        dir.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        Arc::clone(&cancel),
        clock,
        None,
        false,
        StorageMode::Durable,
        2,
    )
    .unwrap();
    let writer_loop = start.boot().expect("the store opens");
    let boot = writer.boot.try_recv().unwrap().unwrap();
    let mut authority =
        OwnerAuthority::from_grant(boot.grant, NonZeroU32::new(3).unwrap()).unwrap();
    let outboxes = (1..=2)
        .map(|owner| {
            authority
                .create_outbox(
                    LogicalOwnerId::new(owner),
                    NonZeroUsize::new(128).unwrap(),
                    NonZeroU32::new(64).unwrap(),
                )
                .unwrap()
        })
        .collect();
    let built = ShardPool::stepped(
        outboxes,
        writer.take_shard_handles(),
        ShardLimits {
            max_targets: 2,
            max_topic_bytes: 32,
            max_payload_bytes: PayloadBytes::new(1024),
        },
        (Arc::new(mqttiumd_contract::access::AllowAll), 0),
        Default::default(),
        Limits::BOUNDED,
        events,
        boot.clock,
        Wake::new(),
        cancel,
    );
    (dir, writer, writer_loop, built)
}

impl Stepped {
    fn new(name: &str) -> Self {
        let (dir, writer, writer_loop, built) = build(name);
        let (pool, shards) =
            built.unwrap_or_else(|(failure, _)| panic!("stepped shards: {:?}", failure.failure));
        Self {
            dir,
            _writer: writer,
            writer_loop,
            writer_waiting: false,
            pool: Rc::new(pool),
            shards,
        }
    }

    /// One writer pass.
    fn writer_turn(&mut self) -> WriterTurn {
        if self.writer_waiting {
            self.writer_loop.requests().take();
        }
        let turn = self.writer_loop.turn();
        self.writer_loop.announce_cancel();
        self.writer_waiting = matches!(turn, WriterTurn::Wait { .. });
        turn
    }

    /// Registration steps of both shards, a writer pass between rounds,
    /// until both shards are registered. Returns the waits the shards
    /// asked for and the writer passes run.
    fn register(&mut self) -> (Vec<Duration>, usize) {
        let mut waits = Vec::new();
        let mut ready = [false, false];
        let mut writer_passes = 0;
        for _ in 0..64 {
            for (index, shard) in self.shards.iter_mut().enumerate() {
                if ready[index] {
                    continue;
                }
                match shard.register().expect("registration") {
                    Registration::Held => panic!("no startup seam holds shard {index}"),
                    Registration::Wait(wait) => waits.push(wait),
                    Registration::Ready => ready[index] = true,
                }
            }
            if ready == [true, true] {
                return (waits, writer_passes);
            }
            self.writer_turn();
            writer_passes += 1;
        }
        panic!("the shards did not register within 64 rounds: {ready:?}");
    }
}

impl Drop for Stepped {
    fn drop(&mut self) {
        #[cfg(feature = "test-hooks")]
        AFTER_FIRST_EMPTY.with(|point| point.borrow_mut().take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Shard registration runs one step at a time between writer passes on
/// the same thread: a shard that is not registered yet asks for its 2 ms
/// wait, the writer answers in its own pass, and each shard then sends
/// its readiness as its thread does.
#[test]
fn stepped_shards_register_between_stepped_writer_passes() {
    let mut stepped = Stepped::new("register");
    for shard in &stepped.shards {
        assert!(
            matches!(shard.ready.try_recv(), Err(TryRecvError::Empty)),
            "no readiness before registration"
        );
    }
    let (waits, writer_passes) = stepped.register();
    assert!(
        writer_passes >= 1,
        "the writer ran between registration steps"
    );
    assert!(!waits.is_empty(), "a shard waited for its registration");
    assert!(
        waits.iter().all(|&wait| wait == Duration::from_millis(2)),
        "{waits:?}"
    );
    for shard in &stepped.shards {
        assert!(matches!(shard.ready.try_recv(), Ok(Ok(()))));
        assert!(shard.exit().is_none());
    }
}

/// A registered shard with nothing to do waits for its idle tick; asked
/// to stop with an empty lane, it exits, its exit result is the thread's
/// `Ok`, and its end of the coordinator's lane is gone.
#[test]
fn a_stepped_shard_waits_its_idle_tick_and_exits_after_stop() {
    let mut stepped = Stepped::new("stop");
    stepped.register();
    for index in 0..2 {
        // The pass reads its clock between `before` and `after`; it waits
        // `min(IDLE_TICK, due - now)` for its next timer (`idle_wait`).
        let mut waited = None;
        for _ in 0..8 {
            let before = Instant::now();
            let pass = stepped.shards[index].pass().unwrap();
            let after = Instant::now();
            if let ShardPass::Wait(wait) = pass {
                waited = Some((wait, before, after));
                break;
            }
        }
        let (wait, before, after) = waited.expect("an idle shard waits");
        let timer = stepped.shards[index]
            .worker
            .as_ref()
            .unwrap()
            .timers
            .earliest();
        let bound = |now: Instant| {
            timer
                .map_or(IDLE_TICK, |due| due.saturating_duration_since(now))
                .min(IDLE_TICK)
        };
        assert!(
            bound(after) <= wait && wait <= bound(before),
            "shard {index} waited {wait:?}, timer {timer:?}, bounds {:?}..{:?}",
            bound(after),
            bound(before)
        );
    }
    stepped.pool.request_stop();
    for index in 0..2 {
        assert!(
            stepped.shards[index].wake.take(),
            "the stop request signals shard {index}"
        );
        let mut passes = 0;
        while stepped.shards[index].exit().is_none() {
            assert!(passes < 4, "shard {index} did not exit after stop");
            stepped.shards[index].pass().unwrap();
            passes += 1;
        }
        assert!(matches!(stepped.shards[index].exit(), Some(Ok(()))));
        assert!(
            matches!(
                stepped.pool.shards[index]
                    .tx
                    .try_send(CoordToShard::Test(ShardTest::Nothing)),
                Err(TrySendError::Disconnected(_))
            ),
            "the exited shard dropped its end of the coordinator's lane"
        );
    }
}

/// At the first `Empty` of the coordinator's lane, the coordinator's
/// last message and then its stop arrive. The shard handles the message
/// before it exits, in the same pass or a later one.
#[cfg(feature = "test-hooks")]
#[test]
fn a_message_and_a_stop_arriving_at_the_first_empty_are_both_seen() {
    let mut stepped = Stepped::new("after-empty");
    stepped.register();
    let marked = Arc::new(AtomicBool::new(false));
    let (pool, flag) = (Rc::clone(&stepped.pool), Arc::clone(&marked));
    let reached = Rc::new(std::cell::Cell::new(false));
    let point_reached = Rc::clone(&reached);
    AFTER_FIRST_EMPTY.with(|point| {
        *point.borrow_mut() = Some((
            LogicalOwnerId::new(1),
            Box::new(move || {
                if point_reached.replace(true) {
                    return;
                }
                let shard = &pool.shards[0];
                assert!(
                    shard
                        .tx
                        .try_send(CoordToShard::Test(ShardTest::Mark(Arc::clone(&flag))))
                        .is_ok()
                );
                shard.stop.store(true, SyncOrdering::Release);
                shard.wake.wake();
            }),
        ));
    });
    let mut passes = Vec::new();
    while stepped.shards[0].exit().is_none() {
        assert!(passes.len() < 4, "shard 0 did not exit: {passes:?}");
        let pass = stepped.shards[0].pass().unwrap();
        passes.push((pass, marked.load(Ordering::Acquire)));
    }
    eprintln!("passes of shard 0 (pass, marked after it): {passes:?}");
    assert!(reached.get(), "the point was reached");
    let (last, marked_at_exit) = *passes.last().unwrap();
    assert_eq!(last, ShardPass::Exit);
    assert!(
        marked_at_exit,
        "the message sent before stop ran before the exit: {passes:?}"
    );
    assert!(matches!(stepped.shards[0].exit(), Some(Ok(()))));
}

/// The startup seam acts on a stepped pool as on a spawned one: the first
/// shard is held until released, and a failed spawn returns the shards it
/// had started with its failure.
#[test]
fn a_stepped_pool_keeps_the_startup_seam() {
    let (release, hold) = mpsc::channel();
    STARTUP_SEAM.with(|seam| {
        *seam.borrow_mut() = Some(StartupSeam {
            fail_spawn_at: usize::MAX,
            hold_first: Some(hold),
            hold_second: None,
            deadline_to: None,
            decided_to: None,
        });
    });
    let mut stepped = Stepped::new("held");
    for _ in 0..2 {
        assert!(matches!(
            stepped.shards[0].register(),
            Ok(Registration::Held)
        ));
    }
    release.send(()).unwrap();
    stepped.register();

    STARTUP_SEAM.with(|seam| {
        *seam.borrow_mut() = Some(StartupSeam {
            fail_spawn_at: 1,
            hold_first: None,
            hold_second: None,
            deadline_to: None,
            decided_to: None,
        });
    });
    let (dir, _writer, _writer_loop, built) = build("fail-spawn");
    let Err((failure, started)) = built else {
        panic!("the second shard's spawn fails");
    };
    assert_eq!(failure.failure.code, "shard_spawn");
    assert_eq!(started.len(), 1, "the first shard was started");
    assert!(
        failure.started.is_some_and(|pool| pool.shards.len() == 1),
        "the failure keeps the pool of the started shard"
    );
    let _ = std::fs::remove_dir_all(dir);
}

/// Ends the process if the step it guards blocks the test thread: a
/// stepped actor that blocks cannot be released by another one, since
/// every actor runs on this thread.
struct Watchdog(Option<mpsc::Sender<()>>);

impl Watchdog {
    fn arm(what: &'static str) -> Self {
        let (done, armed) = mpsc::channel::<()>();
        std::thread::spawn(move || {
            if let Err(mpsc::RecvTimeoutError::Timeout) =
                armed.recv_timeout(Duration::from_secs(60))
            {
                eprintln!("watchdog: {what} blocked the test thread");
                std::process::abort();
            }
        });
        Self(Some(done))
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.0.take());
    }
}

/// What one shard's registration took (`Stepped::register_each`).
#[derive(Debug, Default)]
struct ShardRegistration {
    waits: Vec<Duration>,
    writer_passes: usize,
}

impl Stepped {
    /// The registration of each shard, counted for that shard: before the
    /// first writer pass each shard asks for its 2 ms wait with nothing on
    /// its readiness channel; then a writer pass precedes each round, and
    /// a shard that says `Ready` has its owner's collection ready.
    fn register_each(&mut self) -> [ShardRegistration; 2] {
        let mut taken: [ShardRegistration; 2] = Default::default();
        for (index, shard) in self.shards.iter_mut().enumerate() {
            assert_eq!(
                shard.register().expect("registration"),
                Registration::Wait(Duration::from_millis(2)),
                "shard {index} waits before the writer ran"
            );
            assert!(
                matches!(shard.ready.try_recv(), Err(TryRecvError::Empty)),
                "shard {index} announced nothing before the writer ran"
            );
            taken[index].waits.push(Duration::from_millis(2));
        }
        let mut ready = [false, false];
        for _ in 0..64 {
            self.writer_turn();
            for (index, shard) in self.shards.iter_mut().enumerate() {
                if ready[index] {
                    continue;
                }
                taken[index].writer_passes += 1;
                match shard.register().expect("registration") {
                    Registration::Held => panic!("no startup seam holds shard {index}"),
                    Registration::Wait(wait) => taken[index].waits.push(wait),
                    Registration::Ready => {
                        assert!(
                            shard.worker.as_ref().unwrap().owner.collection_ready(),
                            "shard {index} is ready with its owner's collection"
                        );
                        ready[index] = true;
                    }
                }
            }
            if ready == [true, true] {
                return taken;
            }
        }
        panic!("the shards did not register within 64 writer passes: {ready:?}");
    }

    /// Passes each shard until it waits with no signal pending, consuming a
    /// signal where its thread's wait would: the shard is then asleep.
    fn quiet_waits(&mut self) {
        for (index, shard) in self.shards.iter_mut().enumerate() {
            let mut asleep = false;
            for _ in 0..16 {
                match shard.pass().unwrap() {
                    ShardPass::Wait(_) if !shard.wake.take() => {
                        asleep = true;
                        break;
                    }
                    ShardPass::Wait(_) | ShardPass::Again => {}
                    ShardPass::Exit => panic!("shard {index} exited unasked"),
                }
            }
            assert!(asleep, "shard {index} did not fall asleep");
        }
        for (index, shard) in self.shards.iter().enumerate() {
            assert!(!shard.wake.is_pending(), "shard {index} sleeps unsignalled");
        }
    }
}

/// Registration is a one-way phase, counted per shard: each shard first
/// waits with nothing announced, refuses a pass while it registers, waits
/// for at least one writer pass, and announces its readiness once; another
/// `register` then returns `Ready` at once and sends nothing more.
#[test]
fn registration_is_one_phase_per_shard_and_announced_once() {
    let mut stepped = Stepped::new("one-phase");
    for (index, shard) in stepped.shards.iter_mut().enumerate() {
        let refused = shard.pass().expect_err("no pass while registering");
        assert_eq!(refused.code, "stepped_shard_registering", "shard {index}");
        assert!(shard.exit().is_none(), "a refused pass ends nothing");
    }
    let taken = stepped.register_each();
    for (index, registration) in taken.iter().enumerate() {
        assert!(
            registration.writer_passes >= 1,
            "shard {index}: {registration:?}"
        );
        assert!(
            registration
                .waits
                .iter()
                .all(|&wait| wait == Duration::from_millis(2)),
            "shard {index}: {registration:?}"
        );
    }
    let watchdog = Watchdog::arm("a repeated registration");
    for (index, shard) in stepped.shards.iter_mut().enumerate() {
        assert_eq!(
            shard.register().unwrap(),
            Registration::Ready,
            "shard {index}"
        );
    }
    drop(watchdog);
    for (index, shard) in stepped.shards.iter().enumerate() {
        assert!(
            matches!(shard.ready.try_recv(), Ok(Ok(()))),
            "shard {index}"
        );
        assert!(
            matches!(shard.ready.try_recv(), Err(TryRecvError::Empty)),
            "shard {index} announced its readiness once"
        );
    }
    for shard in &mut stepped.shards {
        assert!(shard.pass().is_ok(), "a registered shard passes");
    }
}

/// With both shards asleep and no signal pending, `request_stop` signals
/// each of them before any pass runs; `None` names no shard left asleep.
fn stop_kicks(stepped: &mut Stepped) -> Option<usize> {
    stepped.register_each();
    stepped.quiet_waits();
    stepped.pool.request_stop();
    (0..2).find(|&index| !stepped.shards[index].wake.is_pending())
}

/// A stop request wakes each sleeping shard, which then exits `Ok` on the
/// return from its wait.
#[test]
fn a_stop_request_wakes_each_sleeping_shard() {
    let mut stepped = Stepped::new("stop-kick");
    assert_eq!(stop_kicks(&mut stepped), None, "both shards are signalled");
    for index in 0..2 {
        assert!(stepped.shards[index].wake.take());
        let mut passes = 0;
        while stepped.shards[index].exit().is_none() {
            assert!(passes < 4, "shard {index} did not exit after stop");
            stepped.shards[index].pass().unwrap();
            passes += 1;
        }
        assert!(matches!(stepped.shards[index].exit(), Some(Ok(()))));
    }
}

/// The witness above catches a stop request that sets a shard's flag
/// without waking it, for either shard, before another pass runs.
#[test]
fn a_stop_request_that_wakes_one_shard_only_is_caught() {
    for (owner, asleep) in [(1, 0), (2, 1)] {
        let mut stepped = Stepped::new("stop-no-kick");
        STOP_WITHOUT_KICK.with(|planted| planted.set(Some(LogicalOwnerId::new(owner))));
        let found = stop_kicks(&mut stepped);
        STOP_WITHOUT_KICK.with(|planted| planted.set(None));
        assert_eq!(found, Some(asleep), "owner {owner}");
    }
}

/// The registration deadline of a stepped shard not started yet.
fn registration_deadline_of(shard: &SteppedShard) -> Instant {
    shard
        .start
        .as_ref()
        .expect("a shard not started")
        .registration_deadline
}

/// A registration whose last drain completes it after its deadline is
/// refused, not reported ready: the clock steps across that drain, from
/// just before the deadline to the deadline, at each step until the
/// registration ends.
#[test]
fn a_registration_completed_after_its_deadline_is_refused() {
    let mut stepped = Stepped::new("late");
    let deadline = registration_deadline_of(&stepped.shards[0]);
    let before = deadline - Duration::from_secs(1);
    let _frozen = crate::mono::Frozen::at(before);
    assert!(matches!(
        stepped.shards[0].register(),
        Ok(Registration::Wait(_))
    ));
    for _ in 0..64 {
        stepped.writer_turn();
        crate::mono::set_frozen(before);
        AFTER_REGISTRATION_CHECK.with(|seam| {
            *seam.borrow_mut() = Some(Box::new(move || crate::mono::set_frozen(deadline)));
        });
        match stepped.shards[0].register() {
            Ok(Registration::Wait(_)) => {}
            Ok(other) => panic!("a registration completed at its deadline was {other:?}"),
            Err(failure) => {
                assert_eq!(failure.code, "shard_receipt_registration_deadline");
                assert!(
                    !matches!(stepped.shards[0].ready.try_recv(), Ok(Ok(()))),
                    "a late registration was announced ready"
                );
                return;
            }
        }
    }
    panic!("the registration did not end within 64 writer passes");
}

/// A shard waits no longer than the time its registration has left.
#[test]
fn a_registration_wait_is_capped_by_its_deadline() {
    let mut stepped = Stepped::new("cap");
    let deadline = registration_deadline_of(&stepped.shards[0]);
    let _frozen = crate::mono::Frozen::at(deadline - Duration::from_millis(1));
    assert_eq!(
        stepped.shards[0].register().unwrap(),
        Registration::Wait(Duration::from_millis(1))
    );
}
