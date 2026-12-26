//! The workers that check credentials off the coordinator, and the lane
//! their verdicts come back by.
//!
//! The coordinator submits one job per CONNECT that carries a user name and
//! a password; it never hashes. The queue is bounded by what the workers
//! drain inside the CONNECT deadline at the table's costliest check, so a
//! job that is accepted can be answered in time: a full queue refuses the
//! job, and its CONNECT waits for a place on the coordinator's side
//! (`AuthState::submit`). A job whose connection has gone (its cancel flag)
//! or whose deadline has passed is dropped unhashed, and a check that, at the
//! pace it runs, would end past its deadline is given up early and answered
//! so (`Verdict::accepted`): under more CONNECTs than the workers can check,
//! they spend their time on checks that end. Each check is judged on its own
//! pace alone: no client's check decides for another's. The verdict names the
//! connection generation and the table generation it was judged under; the
//! coordinator resubmits once a verdict from a table that a reload has
//! replaced.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::sync::Weak;
use std::sync::mpsc::TryRecvError;
use std::time::{Duration, Instant};

// Loom's primitives under `cfg(all(loom, test))` (ADR 0072), and its
// threads; the verdict lane is then `wake::bounded`, which Loom sees, in
// place of the `mpsc` lane, which it does not.
#[cfg(all(loom, test))]
use crate::wake::{LaneReceiver as Receiver, LaneSender as SyncSender, bounded as sync_channel};
#[cfg(all(loom, test))]
use loom::sync::MutexGuard;
#[cfg(all(loom, test))]
use loom::thread::{Builder, JoinHandle};
#[cfg(not(all(loom, test)))]
use std::sync::MutexGuard;
#[cfg(not(all(loom, test)))]
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
#[cfg(not(all(loom, test)))]
use std::thread::{Builder, JoinHandle};

use crate::sync::{Arc, AtomicBool, AtomicU64, Condvar, Mutex, Ordering};

use mqttiumd_contract::ids::ConnectionGeneration;
use zeroize::Zeroizing;

use super::passwd::PasswordFile;
use crate::wake::Wake;

/// Two workers: a flood of costly CONNECTs takes two cores at most.
pub const WORKERS: usize = 2;
/// The most checks one source address may have queued or running, by default
/// (`mqttiumd_auth_per_source`).
pub const PER_SOURCE: u8 = 4;
/// The queue is never deeper than this, whatever the calibration says.
pub const MAX_DEPTH: usize = 4_096;

/// What decides a user's password; the tests count calls.
pub trait Verifier: Send + Sync + 'static {
    /// Whether `password` is `user`'s; an unknown user costs the work of a
    /// known one. `None` when abandoned because `stop`, asked now and then
    /// with the work done and the whole work, answered true.
    fn check(&self, user: &str, password: &[u8], stop: &dyn Fn(u32, u32) -> bool) -> Option<bool>;
}

impl Verifier for PasswordFile {
    fn check(&self, user: &str, password: &[u8], stop: &dyn Fn(u32, u32) -> bool) -> Option<bool> {
        self.check_unless(user, password, stop)
    }
}

/// One CONNECT's credentials to check.
pub struct Job<V> {
    pub connection: ConnectionGeneration,
    /// The generation of `table`: a reload increments it.
    pub table_generation: u64,
    pub table: std::sync::Arc<V>,
    /// Its connection keeps them. Once it has gone, the password is wiped and
    /// freed, at the latest when the check under way ends. The memory of the
    /// user name, 64 KiB at most, is freed with the job.
    pub user: Weak<str>,
    pub password: Weak<Zeroizing<Vec<u8>>>,
    /// When it was given to the pool, and the CONNECT deadline: past it the job
    /// is dropped unhashed.
    pub since: Instant,
    pub deadline: Instant,
    /// Set by the coordinator when the connection has gone.
    pub cancel: Arc<AtomicBool>,
}

/// The user name or the password of a connection that never goes (tests).
#[cfg(test)]
fn kept<T: ?Sized>(value: impl Into<std::sync::Arc<T>>) -> Weak<T> {
    let value = std::mem::ManuallyDrop::new(value.into());
    std::sync::Arc::downgrade(&value)
}

/// A worker's verdict on the credentials of one CONNECT.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Verdict {
    pub connection: ConnectionGeneration,
    pub table_generation: u64,
    /// `None`: the check was given up, the time left before the deadline
    /// being too short for it.
    pub accepted: Option<bool>,
}

/// Why a job was not queued.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refused {
    /// The queue holds what the workers can drain inside the deadline.
    Full,
    /// The pool has stopped.
    Stopped,
}

struct Queue<V> {
    jobs: VecDeque<Job<V>>,
    depth: usize,
    stopped: bool,
    /// The jobs the workers may still take (`None`: any), set by a test.
    #[cfg(test)]
    pops: Option<usize>,
}

struct Shared<V> {
    queue: Mutex<Queue<V>>,
    ready: Condvar,
    /// Hashes computed, for the tests and the statistics.
    hashed: AtomicU64,
    /// Jobs without a whole hash (connection gone, deadline passed or too
    /// near).
    dropped: AtomicU64,
    /// Hashes begun, and verdicts on the lane (tests).
    #[cfg(test)]
    progress: (AtomicU64, AtomicU64),
}

impl<V> Shared<V> {
    fn lock(&self) -> MutexGuard<'_, Queue<V>> {
        // A worker never panics while holding the lock; a poisoned lock
        // still guards a consistent queue.
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The hashing workers and their bounded queue.
pub struct Pool<V: Verifier> {
    shared: Arc<Shared<V>>,
    workers: Vec<JoinHandle<()>>,
}

/// The queue depth two workers drain inside `deadline` when each check
/// costs `max_iterations` at `per_iteration`; at least one job per worker,
/// at most `MAX_DEPTH`.
#[must_use]
pub fn depth_for(deadline: Duration, per_iteration: Duration, max_iterations: u32) -> usize {
    let per_check = per_iteration.saturating_mul(max_iterations.max(1));
    let per_worker = if per_check.is_zero() {
        MAX_DEPTH
    } else {
        usize::try_from(deadline.as_nanos() / per_check.as_nanos()).unwrap_or(MAX_DEPTH)
    };
    per_worker.saturating_mul(WORKERS).clamp(WORKERS, MAX_DEPTH)
}

impl<V: Verifier> Pool<V> {
    /// Starts `WORKERS` threads; each verdict goes to `results`.
    ///
    /// # Errors
    /// A worker thread that could not be started.
    pub fn start(depth: usize, results: ResultSender) -> std::io::Result<Self> {
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                jobs: VecDeque::new(),
                depth: depth.clamp(1, MAX_DEPTH),
                stopped: false,
                #[cfg(test)]
                pops: None,
            }),
            ready: Condvar::new(),
            hashed: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            #[cfg(test)]
            progress: (AtomicU64::new(0), AtomicU64::new(0)),
        });
        let mut pool = Self {
            shared,
            workers: Vec::with_capacity(WORKERS),
        };
        for index in 0..WORKERS {
            let shared = Arc::clone(&pool.shared);
            let results = results.clone();
            let handle = Builder::new()
                .name(format!("mqttiumd-auth-{index}"))
                .spawn(move || work(&shared, &results))?;
            pool.workers.push(handle);
        }
        Ok(pool)
    }

    /// Queues `job`, or hands it back with the reason at once.
    ///
    /// # Errors
    /// `Full` when the queue holds `depth` jobs; `Stopped` after `stop`.
    pub fn submit(&self, job: Job<V>) -> Result<(), (Refused, Job<V>)> {
        let mut queue = self.shared.lock();
        if queue.stopped {
            return Err((Refused::Stopped, job));
        }
        if queue.jobs.len() >= queue.depth {
            // A job whose connection has gone holds no place.
            let before = queue.jobs.len();
            queue
                .jobs
                .retain(|queued| !queued.cancel.load(Ordering::Acquire));
            let dropped = before - queue.jobs.len();
            self.shared
                .dropped
                .fetch_add(dropped as u64, Ordering::Relaxed);
        }
        if queue.jobs.len() >= queue.depth {
            return Err((Refused::Full, job));
        }
        queue.jobs.push_back(job);
        drop(queue);
        self.shared.ready.notify_one();
        Ok(())
    }

    /// Reads the hashes computed so far, from any thread.
    #[cfg(test)]
    pub fn hashed_probe(&self) -> impl Fn() -> u64 + use<V> {
        let shared = Arc::clone(&self.shared);
        move || shared.hashed.load(Ordering::Relaxed)
    }

    /// The workers take at most `pops` more jobs (`None`: any).
    #[cfg(test)]
    pub fn allow_pops(&self, pops: Option<usize>) {
        self.shared.lock().pops = pops;
        self.shared.ready.notify_all();
    }

    /// The queue holds nothing from now on: every job submitted is refused
    /// as `Full`.
    #[cfg(test)]
    pub fn refuse_jobs(&self) {
        self.shared.lock().depth = 0;
    }

    /// Sets the queue depth (a reload recomputes it). Jobs already queued
    /// stay.
    pub fn set_depth(&self, depth: usize) {
        self.shared.lock().depth = depth.clamp(1, MAX_DEPTH);
    }

    /// The queue depth in force.
    #[must_use]
    pub fn depth(&self) -> usize {
        self.shared.lock().depth
    }

    /// Jobs waiting for a worker.
    #[must_use]
    pub fn queued(&self) -> usize {
        self.shared.lock().jobs.len()
    }

    /// Hashes computed since the start.
    #[must_use]
    pub fn hashed(&self) -> u64 {
        self.shared.hashed.load(Ordering::Relaxed)
    }

    /// Jobs dropped without a whole hash since the start.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Hashes begun, and verdicts sent on the lane, since the start.
    #[cfg(test)]
    #[must_use]
    pub fn progress(&self) -> (u64, u64) {
        let (begun, sent) = &self.shared.progress;
        (begun.load(Ordering::Acquire), sent.load(Ordering::Acquire))
    }

    /// Stops the workers after the check each one is running; queued jobs
    /// are dropped unhashed.
    pub fn stop(&mut self) {
        {
            let mut queue = self.shared.lock();
            queue.stopped = true;
            queue.jobs.clear();
        }
        self.shared.ready.notify_all();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<V: Verifier> Drop for Pool<V> {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The pace of a running check, read each time it asks whether to stop.
struct Pace {
    asked: Instant,
    done: u32,
    /// The least time an iteration took between two questions.
    fastest: Duration,
}

impl Pace {
    fn new(begun: Instant) -> Self {
        Self {
            asked: begun,
            done: 0,
            fastest: Duration::MAX,
        }
    }

    /// Whether a check that has done `done` iterations of `all` ends after
    /// `deadline`, were the others all as fast as the fastest so far: a pause
    /// of the thread slows those it falls on, not the next ones. Judged from
    /// the second question and a sixty-fourth of the work on: that is what a
    /// check too late costs.
    fn ends_after(&mut self, now: Instant, deadline: Instant, done: u32, all: u32) -> bool {
        let first = self.done == 0;
        let took = now.saturating_duration_since(self.asked);
        self.fastest = self.fastest.min(took / (done - self.done).max(1));
        (self.asked, self.done) = (now, done);
        !first
            && done >= all / 64
            && self.fastest * (all - done) > deadline.saturating_duration_since(now)
    }
}

fn work<V: Verifier>(shared: &Shared<V>, results: &ResultSender) {
    loop {
        let job = {
            let mut queue = shared.lock();
            loop {
                if queue.stopped {
                    return;
                }
                #[cfg(test)]
                let held = queue.pops == Some(0);
                #[cfg(not(test))]
                let held = false;
                if !held && let Some(job) = queue.jobs.pop_front() {
                    #[cfg(test)]
                    if let Some(pops) = queue.pops.as_mut() {
                        *pops -= 1;
                    }
                    break job;
                }
                queue = shared
                    .ready
                    .wait(queue)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        };
        let begun = crate::mono::now();
        crate::gaps::nothing_before(begun);
        let deadline = || crate::gaps::judged_at(job.since, job.deadline);
        let (Some(user), Some(password), false) = (
            job.user.upgrade(),
            job.password.upgrade(),
            job.cancel.load(Ordering::Acquire) || begun >= deadline(),
        ) else {
            shared.dropped.fetch_add(1, Ordering::Relaxed);
            continue;
        };
        // The connection may go while its check runs, or the check prove too
        // slow for the time left: it stops.
        let pace = RefCell::new(Pace::new(begun));
        let stop = |done, all| {
            let now = crate::mono::now();
            crate::gaps::look(now);
            job.cancel.load(Ordering::Acquire)
                || pace.borrow_mut().ends_after(now, deadline(), done, all)
        };
        #[cfg(test)]
        shared.progress.0.fetch_add(1, Ordering::AcqRel);
        let accepted = job.table.check(&user, &password, &stop);
        let ended = if accepted.is_some() {
            &shared.hashed
        } else {
            &shared.dropped
        };
        ended.fetch_add(1, Ordering::Relaxed);
        if job.cancel.load(Ordering::Acquire) {
            continue;
        }
        let verdict = Verdict {
            connection: job.connection,
            table_generation: job.table_generation,
            accepted,
        };
        drop(job);
        if results.send(verdict).is_err() {
            // The coordinator has gone: the broker is stopping.
            return;
        }
        #[cfg(test)]
        shared.progress.1.fetch_add(1, Ordering::AcqRel);
    }
}

/// The checks each source address has queued or running, kept by the
/// coordinator: the next CONNECT of a source at its limit waits for one of
/// them to end (`room::Room`).
#[derive(Debug)]
pub struct SourceCounts {
    counts: std::collections::HashMap<std::net::IpAddr, u8>,
    limit: u8,
}

impl SourceCounts {
    /// At most `limit` slots per source.
    #[must_use]
    pub fn new(limit: u8) -> Self {
        Self {
            counts: std::collections::HashMap::new(),
            limit,
        }
    }

    /// The slots one source may hold.
    #[must_use]
    pub fn limit(&self) -> u8 {
        self.limit
    }

    /// Takes one slot for `source`, or answers false at the cap.
    pub fn try_take(&mut self, source: std::net::IpAddr) -> bool {
        let count = self.counts.entry(source).or_insert(0);
        if *count >= self.limit {
            return false;
        }
        *count += 1;
        true
    }

    /// Gives back a slot of `source` (its verdict came, or its connection
    /// went).
    pub fn release(&mut self, source: std::net::IpAddr) {
        if let std::collections::hash_map::Entry::Occupied(mut entry) = self.counts.entry(source) {
            *entry.get_mut() -= 1;
            if *entry.get() == 0 {
                entry.remove();
            }
        }
    }

    /// The slots `source` holds.
    #[must_use]
    pub fn held(&self, source: std::net::IpAddr) -> u8 {
        self.counts.get(&source).copied().unwrap_or(0)
    }
}

/// The coordinator's end of the lane: `Runtime::drain_auth_results` reads it.
pub struct ResultLane {
    receiver: Receiver<Verdict>,
}

/// A worker's end of the lane: a verdict sent wakes the coordinator.
#[derive(Clone)]
pub struct ResultSender {
    sender: SyncSender<Verdict>,
    wake: Wake,
}

/// A lane of `capacity` verdicts that wakes `wake` on each one. A worker
/// waits while the lane is full, so no verdict is lost. `MAX_DEPTH +
/// WORKERS` holds what a stalled coordinator finds (a full queue and a
/// check per worker), but the coordinator reads the lane once a pass, and a
/// pass takes CONNECTs while the workers hash, so a worker can wait until
/// the next pass reads the lane (`AuthState::lane_due`; each verdict sent
/// signals that pass). The coordinator's
/// end is dropped before the pool stops (`AuthState`'s `Drop`), so that a
/// waiting worker ends.
#[must_use]
pub fn result_lane(capacity: usize, wake: Wake) -> (ResultSender, ResultLane) {
    let (sender, receiver) = sync_channel(capacity);
    (ResultSender { sender, wake }, ResultLane { receiver })
}

impl ResultSender {
    /// Hands a verdict to the coordinator and wakes it.
    ///
    /// # Errors
    /// The coordinator's end has been dropped.
    pub fn send(&self, verdict: Verdict) -> Result<(), Verdict> {
        self.sender.send(verdict).map_err(|e| e.0)?;
        self.wake.wake();
        Ok(())
    }
}

impl ResultLane {
    /// The next verdict, if one is waiting.
    ///
    /// # Errors
    /// Every worker has gone.
    pub fn try_next(&self) -> Result<Option<Verdict>, TryRecvError> {
        match self.receiver.try_recv() {
            Ok(verdict) => Ok(Some(verdict)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(disconnected) => Err(disconnected),
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests;

#[cfg(all(loom, test))]
pub(crate) mod loom_tests;
