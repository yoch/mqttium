use super::*;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::AtomicUsize;

/// Counts checks; holds each one while `gate` is closed.
#[derive(Default)]
struct Counting {
    checks: AtomicUsize,
    running: AtomicUsize,
    gate: Mutex<bool>,
    opened: Condvar,
}

impl Counting {
    fn closed() -> Self {
        Self::default()
    }

    fn open() -> Self {
        let c = Self::default();
        *c.gate.lock().unwrap() = true;
        c
    }

    fn release(&self) {
        *self.gate.lock().unwrap() = true;
        self.opened.notify_all();
    }
}

impl Verifier for Counting {
    fn check(&self, user: &str, password: &[u8], _stop: &dyn Fn() -> bool) -> Option<bool> {
        self.checks.fetch_add(1, Ordering::SeqCst);
        self.running.fetch_add(1, Ordering::SeqCst);
        let mut open = self.gate.lock().unwrap();
        while !*open {
            open = self.opened.wait(open).unwrap();
        }
        drop(open);
        self.running.fetch_sub(1, Ordering::SeqCst);
        Some(user == "good" && password == b"pw")
    }
}

fn generation(n: u64) -> ConnectionGeneration {
    ConnectionGeneration::new(n)
}

fn job(table: &Arc<Counting>, n: u64, user: &str, deadline: Instant) -> Job<Counting> {
    Job {
        connection: generation(n),
        table_generation: 1,
        table: Arc::clone(table),
        user: user.into(),
        password: Zeroizing::new(b"pw".to_vec()),
        deadline,
        budget: Duration::from_secs(60),
        cancel: Arc::new(AtomicBool::new(false)),
    }
}

fn later() -> Instant {
    crate::mono::now() + Duration::from_secs(60)
}

/// Waits (bounded) for `n` verdicts.
fn verdicts(lane: &ResultLane, n: usize) -> Vec<Verdict> {
    let until = Instant::now() + Duration::from_secs(10);
    let mut out = Vec::new();
    while out.len() < n {
        assert!(Instant::now() < until, "verdicts did not arrive: {out:?}");
        match lane.try_next().unwrap() {
            Some(v) => out.push(v),
            None => std::thread::sleep(Duration::from_millis(1)),
        }
    }
    out
}

fn wait_for(what: &str, cond: impl Fn() -> bool) {
    let until = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < until, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn verdicts_name_connection_and_table() {
    let table = Arc::new(Counting::open());
    let (results, lane) = result_lane(MAX_DEPTH + WORKERS, Wake::new());
    let pool = Pool::start(8, results).unwrap();
    pool.submit(job(&table, 1, "good", later()))
        .map_err(|e| e.0)
        .unwrap();
    let mut bad = job(&table, 2, "bad", later());
    bad.table_generation = 7;
    pool.submit(bad).map_err(|e| e.0).unwrap();
    let mut got = verdicts(&lane, 2);
    got.sort_by_key(|v| v.connection);
    assert_eq!(
        got,
        vec![
            Verdict {
                connection: generation(1),
                table_generation: 1,
                accepted: Some(true)
            },
            Verdict {
                connection: generation(2),
                table_generation: 7,
                accepted: Some(false)
            },
        ]
    );
}

#[test]
fn expired_jobs_dropped_unhashed() {
    let table = Arc::new(Counting::open());
    let (results, lane) = result_lane(MAX_DEPTH + WORKERS, Wake::new());
    let pool = Pool::start(8, results).unwrap();
    let expired = job(
        &table,
        1,
        "good",
        crate::mono::now() - Duration::from_millis(1),
    );
    let cancelled = job(&table, 2, "good", later());
    cancelled.cancel.store(true, Ordering::Release);
    pool.submit(expired).map_err(|e| e.0).unwrap();
    pool.submit(cancelled).map_err(|e| e.0).unwrap();
    wait_for("two drops", || pool.dropped() == 2);
    pool.submit(job(&table, 3, "good", later()))
        .map_err(|e| e.0)
        .unwrap();
    let got = verdicts(&lane, 1);
    assert_eq!(got[0].connection, generation(3));
    assert_eq!(
        table.checks.load(Ordering::SeqCst),
        1,
        "only the live job is hashed"
    );
    assert_eq!(pool.hashed(), 1);
    assert!(
        lane.try_next().unwrap().is_none(),
        "a dropped job has no verdict"
    );
}

#[test]
fn full_queue_answers_busy() {
    let table = Arc::new(Counting::closed());
    let (results, lane) = result_lane(MAX_DEPTH + WORKERS, Wake::new());
    let pool = Pool::start(2, results).unwrap();
    for n in 1..=2 {
        pool.submit(job(&table, n, "good", later()))
            .map_err(|e| e.0)
            .unwrap();
    }
    // Both workers hold a job; the queue is empty again.
    wait_for("both workers busy", || {
        table.running.load(Ordering::SeqCst) == 2
    });
    for n in 3..=4 {
        pool.submit(job(&table, n, "good", later()))
            .map_err(|e| e.0)
            .unwrap();
    }
    let started = Instant::now();
    let refused = pool.submit(job(&table, 5, "good", later()));
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "refused at once"
    );
    assert_eq!(refused.err().map(|e| e.0), Some(Refused::Full));
    table.release();
    assert_eq!(verdicts(&lane, 4).len(), 4);
    assert_eq!(table.checks.load(Ordering::SeqCst), 4);
}

#[test]
fn stopped_pool_refuses_and_drops_queue() {
    let table = Arc::new(Counting::open());
    let (results, _lane) = result_lane(MAX_DEPTH + WORKERS, Wake::new());
    let mut pool = Pool::start(4, results).unwrap();
    pool.stop();
    let refused = pool.submit(job(&table, 1, "good", later()));
    assert_eq!(refused.err().map(|e| e.0), Some(Refused::Stopped));
}

#[test]
fn per_source_cap() {
    let mut counts = SourceCounts::new(PER_SOURCE);
    let a = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    let b = IpAddr::V6(Ipv6Addr::LOCALHOST);
    for _ in 0..PER_SOURCE {
        assert!(counts.try_take(a));
    }
    assert!(
        !counts.try_take(a),
        "a fifth pending hash from one address is refused"
    );
    assert!(counts.try_take(b), "another address is not affected");
    counts.release(a);
    assert!(counts.try_take(a), "a released slot is taken again");
    for _ in 0..PER_SOURCE {
        counts.release(a);
    }
    assert_eq!(counts.held(a), 0);
    counts.release(a);
    assert_eq!(counts.held(a), 0, "an extra release does not underflow");
}

#[test]
fn depth_drains_inside_the_deadline() {
    let deadline = Duration::from_secs(3);
    // 20,000 iterations at 1 us: 20 ms a check, 150 a worker.
    assert_eq!(depth_for(deadline, Duration::from_micros(1), 20_000), 300);
    // A check longer than the deadline still lets each worker hold one.
    assert_eq!(
        depth_for(deadline, Duration::from_millis(1), 200_000),
        WORKERS
    );
    // Free checks are bounded.
    assert_eq!(depth_for(deadline, Duration::ZERO, 1), MAX_DEPTH);
    assert_eq!(depth_for(deadline, Duration::from_nanos(1), 1), MAX_DEPTH);
}

#[test]
fn a_cancelled_check_stops_while_running() {
    let started = std::sync::Arc::new(AtomicBool::new(false));
    let stop_after = {
        let started = std::sync::Arc::clone(&started);
        move || {
            started.store(true, Ordering::SeqCst);
            true
        }
    };
    let table = crate::auth::passwd::PasswordFile::parse(b"", 200_000).unwrap();
    assert_eq!(Verifier::check(&table, "x", b"y", &|| false), Some(false));
    assert_eq!(
        crate::auth::passwd::pbkdf2_sha512_unless(b"pw", &[0; 12], 200_000, &stop_after),
        None
    );
    assert!(started.load(Ordering::SeqCst));
}

/// What a check costs and when its CONNECT is due, in milliseconds after
/// the start.
#[derive(Clone, Copy)]
struct Timed {
    cost: u64,
    due: u64,
}

/// Its checks take no real time: job `n` moves the frozen clock of the
/// worker's thread by what it costs, or to its deadline, where the
/// coordinator stops a check. The worker ends with the last job.
struct Virtual {
    start: Instant,
    jobs: Vec<Timed>,
    /// The jobs whose check began, and whether it ended.
    checks: Mutex<Vec<(usize, bool)>>,
    pool: std::sync::Weak<Shared<Virtual>>,
}

impl Verifier for Virtual {
    fn check(&self, user: &str, _password: &[u8], _stop: &dyn Fn() -> bool) -> Option<bool> {
        let n: usize = user.parse().unwrap();
        let job = self.jobs[n];
        let end = crate::mono::now() + Duration::from_millis(job.cost);
        let due = self.start + Duration::from_millis(job.due);
        crate::mono::set_frozen(end.min(due));
        self.checks.lock().unwrap().push((n, end < due));
        if n + 1 == self.jobs.len() {
            self.pool.upgrade().unwrap().lock().stopped = true;
        }
        (end < due).then_some(true)
    }
}

/// Has one worker serve `jobs`, all queued, on a frozen clock: the checks
/// begun, each with whether it ended, and the jobs answered without one. The
/// last job must be checked. Every CONNECT had three seconds.
fn served(jobs: Vec<Timed>) -> (Vec<(usize, bool)>, Vec<usize>) {
    let start = Instant::now();
    let _clock = crate::mono::Frozen::at(start);
    let (results, lane) = result_lane(MAX_DEPTH + WORKERS, Wake::new());
    // Its own workers, on the real clock, end before a job is queued.
    let mut pool = Pool::start(jobs.len(), results.clone()).unwrap();
    pool.stop();
    pool.shared.lock().stopped = false;
    let table = Arc::new(Virtual {
        start,
        jobs,
        checks: Mutex::new(Vec::new()),
        pool: Arc::downgrade(&pool.shared),
    });
    for (n, one) in table.jobs.iter().enumerate() {
        let queued = pool.submit(Job {
            connection: generation(n as u64),
            table_generation: 1,
            table: Arc::clone(&table),
            user: n.to_string().into(),
            password: Zeroizing::new(b"pw".to_vec()),
            deadline: start + Duration::from_millis(one.due),
            budget: Duration::from_secs(3),
            cancel: Arc::new(AtomicBool::new(false)),
        });
        assert!(queued.is_ok(), "job {n} refused");
    }
    work(&pool.shared, &results);
    let mut unchecked = Vec::new();
    while let Some(verdict) = lane.try_next().unwrap() {
        if verdict.accepted.is_none() {
            unchecked.push(usize::try_from(verdict.connection.get()).unwrap());
        }
    }
    let checks = table.checks.lock().unwrap().clone();
    (checks, unchecked)
}

/// CONNECTs due every 50 ms, each check taking 90 ms: the worker cannot
/// serve them all, and the oldest always has the least time left. It checks
/// as many as it has time for, and the others are answered without a check.
#[test]
fn a_worker_behind_spends_its_time_on_checks_that_end() {
    let jobs: Vec<Timed> = (1..=60)
        .map(|n| Timed {
            cost: 90,
            due: 50 * n,
        })
        .collect();
    let (checks, unchecked) = served(jobs);
    let ended = checks.iter().filter(|(_, ended)| *ended).count();
    // The first one, begun before any duration was known, was stopped.
    assert_eq!(checks.len() - ended, 1, "{checks:?}");
    assert!(
        ended >= 30,
        "{ended} checks of 90 ms ended in 3 s: {checks:?}"
    );
    assert_eq!(checks.len() + unchecked.len(), 60, "{unchecked:?}");
}

/// A check stopped at its deadline says that they take longer, up to the
/// whole budget: a CONNECT with two seconds left is then not checked, and
/// one that has nearly all its budget always is, so the worker learns when
/// the checks are fast again.
#[test]
fn a_check_that_was_too_slow_does_not_stop_the_next_ones() {
    let slow = Timed {
        cost: 5_000,
        due: 3_000,
    };
    let quick = |due| Timed { cost: 20, due };
    // The slow one is stopped at 3,000, when the next has 2,000 left.
    let jobs = vec![slow, quick(5_000), quick(5_900), quick(5_020), quick(3_100)];
    let (checks, unchecked) = served(jobs);
    assert_eq!(checks, [(0, false), (2, true), (3, true), (4, true)]);
    assert_eq!(unchecked, [1]);
}

/// Another client's check, of a line that costs fifteen times more, ends
/// just before one that has 300 ms left for its 30 ms: that one is checked.
/// Whoever names an unknown user costs the most the file can ask for.
#[test]
fn a_costly_check_does_not_decide_for_a_cheap_one() {
    let costly = |due| Timed { cost: 450, due };
    let cheap = |due| Timed { cost: 30, due };
    let jobs = vec![costly(1_000), cheap(750), costly(1_100), cheap(1_230)];
    let (checks, unchecked) = served(jobs);
    assert_eq!(checks, [(0, true), (1, true), (2, true), (3, true)]);
    assert!(unchecked.is_empty(), "{unchecked:?}");
}
