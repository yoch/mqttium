//! Readiness-driven I/O threads (ADR 0044).
//!
//! A reactor thread owns the transport tasks registered with it. A task is
//! a non-blocking state machine: [`Driven::turn`] attempts everything the
//! task could do and reports whether it advanced. A turn never depends on
//! which event caused it, so a spurious or stale readiness event is
//! harmless. A reactor runs a task when
//!
//! - its socket became readable or writable;
//! - the core published a frame for it, consumed from a lane the task
//!   found full, or cancelled it ([`Link::notify`]);
//! - it holds a time-bound state (a handshake, a partial packet, a
//!   receipt a full lane refused, an unfinished write): such a task
//!   reports the earliest instant at which a turn fires one of its own
//!   timers ([`Turn::deadline`]), and the reactor runs it again then, not
//!   before. Its thread sleeps until the earliest deadline of its tasks.
//!
//! An idle connection costs nothing between events, and a waiting one
//! nothing before its deadline. Nothing here knows MQTT, TLS or the store.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::io;
use std::os::fd::RawFd;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use mio::unix::SourceFd;
use mio::{Events, Interest, Poll, Token, Waker};

// `Link::dirty`, which the Loom harnesses of `Link::notify` model.
use crate::sync::AtomicU64 as SyncAtomicU64;
use crate::wake::{Wake, publication_fence};

/// Consecutive turns one task may take before the others are served, if
/// the pass has not spent [`BURST_TIME`] first.
pub(super) const TURNS: usize = 64;
/// Time a pass over the ready tasks may take before a task that still
/// advances yields its thread: a turn that moves large publications costs
/// milliseconds, and 64 of them kept the other tasks of the thread waiting
/// for 350 ms. A task always gets its first turn of a pass.
pub(super) const BURST_TIME: Duration = Duration::from_micros(500);
/// Consecutive due-deadline tasks run before an ordinary ready task gets
/// reserved service, preventing successive due cohorts from starving ordinary
/// work while keeping timely deadline priority.
const DUE_SHARE: usize = 4;
const WAKER: Token = Token(usize::MAX);

/// Readiness interests registered on a transport descriptor.
/// On Linux/Android, `Interest::PRIORITY` (`EPOLLPRI`) is requested only for
/// tasks that may rest after a short read without a confirming `EAGAIN`
/// (`Driven::wants_priority_events`): freshly accepted plain-TCP and TLS
/// transports; adopted streams always drain to `EAGAIN` and stay on
/// `READABLE | WRITABLE`.
#[inline]
fn registration_interest(priority: bool) -> Interest {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if priority {
        return Interest::READABLE | Interest::WRITABLE | Interest::PRIORITY;
    }
    let _ = priority;
    Interest::READABLE | Interest::WRITABLE
}
const UNREGISTERED_GEN: u64 = u64::MAX;
static CONFIGURED_THREADS: AtomicUsize = AtomicUsize::new(0);

/// Sets the reactor thread count used when the shared pool initializes.
pub fn configure_threads(threads: usize) {
    CONFIGURED_THREADS.store(threads.clamp(1, 32), Ordering::Relaxed);
}

/// Default reactor count: matches available CPU parallelism within `[2, 4]`.
#[must_use]
pub fn default_threads() -> usize {
    thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(2)
        .clamp(2, 4)
}

/// The threads of the shared pool: those configured, or the default.
pub(super) fn threads() -> usize {
    match CONFIGURED_THREADS.load(Ordering::Relaxed) {
        0 => default_threads(),
        n => n,
    }
}

/// What one turn of a task did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Turn {
    /// Bytes or values moved. A task is run again while it advances, unless
    /// it also reports [`Self::settled`].
    pub progress: bool,
    /// The earliest instant at which a turn fires a timer of the task (a
    /// handshake, a partial packet, a write, a refused receipt), if it
    /// holds one whose next turn checks it. The task is run again at that
    /// instant even without an event. A task that waits for an event only
    /// (readiness, a frame, a returned credit, a value the core took from
    /// a full lane) reports none.
    pub deadline: Option<Instant>,
    /// The turn left no work a follow-up turn could act on without a new
    /// event or notification (no read debt, leftover bytes, active or
    /// pending output, stalled lane, or in-progress parse). The reactor
    /// skips both the burst-time clock read and the confirming empty turn.
    pub settled: bool,
}

/// A transport task a reactor drives.
pub(crate) trait Driven: Send {
    /// The descriptor whose readiness runs the task.
    fn descriptor(&self) -> RawFd;
    /// One bounded, non-blocking step using the reactor thread's reusable
    /// scratch buffers. An error is terminal.
    fn turn(&mut self, scratch: &mut super::ReactorScratch) -> Result<Turn, &'static str>;
    /// The poll reported the descriptor readable, closed for reading, in error,
    /// or carrying priority/urgent data (`EPOLLPRI`); `must_drain` is set for
    /// the last three. Called before the turn that this readiness runs. A task
    /// that reads only while readiness is owed (it observed EAGAIN since the
    /// last such report) loses nothing under edge-triggered polling: every
    /// arrival after that EAGAIN is reported again. An end, error, or TCP
    /// urgent mark can cause a short read while further bytes or EOF are
    /// already queued with no later edge, so `must_drain` disables short-read
    /// rest for the rest of that connection.
    fn readable(&mut self, _must_drain: bool) {}
    /// The poll reported that the peer ended its input, whether or not the
    /// task has read, or may read now, what comes before that end. Called
    /// before the turn that this readiness runs.
    fn input_closed(&mut self) {}
    /// Whether one turn of this task is a short, bounded plain-socket step
    /// with a non-blocking system clock that may run under the reactor pass's
    /// coordinator-wake hold. Tasks whose turns can perform heavier work (such
    /// as TLS handshakes/crypto or caller-supplied clocks) return `false` so
    /// earlier publications flush before entering `turn`.
    fn may_hold_core_wakes(&self) -> bool {
        false
    }
    /// Whether this task needs `EPOLLPRI` (`Interest::PRIORITY`) readiness on
    /// Linux/Android because it rests on short reads without a confirming
    /// `EAGAIN`. Tasks that always drain to `EAGAIN` (adopted streams)
    /// return `false`.
    fn wants_priority_events(&self) -> bool {
        false
    }
    /// Publishes the terminal facts of the task. Called once, last.
    fn finish(self: Box<Self>, code: &'static str);
    /// `model-trace`: the run the task's steps are recorded for, 0 for none.
    #[cfg(feature = "model-trace")]
    fn trace_run(&self) -> u64 {
        0
    }
    /// `model-trace`: the connection, if it is recorded for a lifecycle
    /// family (`shard-detach`).
    #[cfg(feature = "model-trace")]
    fn family_core(&self) -> Option<std::sync::Arc<super::ConnCore>> {
        None
    }
    /// The planted defect of the `transport-credit` trace check.
    #[cfg(test)]
    fn planted_finished_first(&self) -> bool {
        false
    }
    /// A hold of `retire` before it sets `finished` (`shard-detach`).
    #[cfg(test)]
    fn finish_hold(&self) -> Option<super::FinishHold> {
        None
    }
}

/// `model-trace`: `retire` set `finished`, which the core's load sees.
#[cfg(feature = "model-trace")]
fn finished_record(run: u64) {
    crate::model_trace::emit_product(run, "credit", "task", || {
        crate::model_trace::Record::new(
            crate::model_trace::Actor::Thread,
            "Flag",
            serde_json::json!({}),
        )
        .send(crate::model_trace::Cause::Named("finished".to_owned()))
    });
}

/// The core's handle on one registered task.
pub(crate) struct Link {
    shared: Arc<Shared>,
    wake: Wake,
    /// Packed `(generation << 32) | slot`, or `UNREGISTERED_GEN` while not
    /// registered. Enables zero-`Arc` wake messages on the hot path.
    slot_gen: AtomicU64,
    /// The run asked and not taken yet: 0 for none, `ASKED` when the
    /// thread that asked it woke the reactor after its push, otherwise the
    /// mark of the thread that asked it under its hold (`thread_mark`),
    /// whose wake-up waits for the end of that hold.
    dirty: SyncAtomicU64,
    owed: AtomicBool,
    finished: AtomicBool,
    /// The runs of the task completed so far, whether one is queued or in
    /// progress, and whether the last one ended with nothing left to do
    /// (`Link::settled_runs`). Written by the reactor's thread only.
    #[cfg(test)]
    runs: AtomicU64,
    /// Tests: the gate of the replay that created the link, if any.
    #[cfg(test)]
    gate: Option<Arc<StepGate>>,
    /// Tests: the task finished and the core was signalled after it.
    #[cfg(test)]
    ended: AtomicBool,
}

/// Tests: the runs of the tasks a replay created, deferred while one of
/// its actors steps. A replay steps an actor on its own thread while the
/// transports run on the reactor threads: a run the step asked for (a
/// close, a frame queued) would otherwise race the rest of the step, which
/// may read what the run publishes (a task finished, a write receipt, an
/// acknowledgement routed to a shard) or not, by real timing. While the
/// gate is closed, a reactor that comes to run such a task leaves it out
/// of its ready line and keeps it for the gate; opening the gate asks a
/// run of each task kept, as the deferred readiness would. A run already
/// in progress when the gate closes is not stopped. A task no run was
/// asked for is never run by the gate.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct StepGate {
    state: Mutex<GateState>,
}

#[cfg(test)]
#[derive(Default)]
struct GateState {
    closed: bool,
    deferred: Vec<Arc<Link>>,
}

#[cfg(test)]
impl StepGate {
    /// From now on the runs of the gated tasks are deferred.
    pub(crate) fn close(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
    }

    /// Runs are no longer deferred, and each deferred one is asked again.
    pub(crate) fn open(&self) {
        let deferred = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = false;
            std::mem::take(&mut state.deferred)
        };
        for link in deferred {
            link.notify();
        }
    }

    /// On a reactor thread: whether the run of `link` is deferred, decided
    /// under the lock `open` takes, so that no deferred run is left behind.
    fn defer(&self, link: &Arc<Link>) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed && !state.deferred.iter().any(|kept| Arc::ptr_eq(kept, link)) {
            state.deferred.push(Arc::clone(link));
        }
        state.closed
    }

    /// Number of links currently deferred by this gate.
    pub(super) fn deferred_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .deferred
            .len()
    }
}

#[cfg(test)]
thread_local! {
    /// The gate the links created on this thread carry.
    static NEW_LINK_GATE: std::cell::RefCell<Option<Arc<StepGate>>> =
        const { std::cell::RefCell::new(None) };
}

/// Tests: the links created on this thread from now on carry `gate`.
#[cfg(test)]
pub(crate) fn gate_new_links_for_test(gate: Arc<StepGate>) {
    NEW_LINK_GATE.with(|new| *new.borrow_mut() = Some(gate));
}

/// Tests: the links created on this thread from now on no longer carry
/// `gate`, if they did.
#[cfg(test)]
pub(crate) fn ungate_new_links_for_test(gate: &Arc<StepGate>) {
    NEW_LINK_GATE.with(|new| {
        let mut new = new.borrow_mut();
        if new.as_ref().is_some_and(|kept| Arc::ptr_eq(kept, gate)) {
            *new = None;
        }
    });
}

impl Link {
    /// Tests: the task finished and, after it, signalled the core: the
    /// last thing its reactor does for it.
    #[cfg(test)]
    pub(crate) fn ended_for_test(&self) -> bool {
        self.ended.load(Ordering::SeqCst)
    }

    /// Whether the task rests: no run asked for (`dirty`), none queued
    /// or in progress, and the last one ended idle (its last turn moved
    /// nothing, reported no deadline and left the task out of the ready
    /// line).
    /// Read without asking anything of the reactor.
    #[cfg(test)]
    pub(crate) fn rests(&self) -> bool {
        let runs = self.runs.load(Ordering::SeqCst);
        self.dirty.load(Ordering::SeqCst) == 0 && runs & 0b11 == 0b01
    }

    /// The reactor queued a run of the task, or is about to: set before it
    /// clears `dirty`, so that `rests` never sees a gap.
    #[cfg(test)]
    fn mark_busy(&self) {
        self.runs.fetch_or(0b10, Ordering::SeqCst);
    }

    /// Whether both tasks run on one reactor thread.
    #[cfg(all(test, feature = "model-trace"))]
    pub(crate) fn same_reactor(&self, other: &Link) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// Asks the reactor to run the task. Idempotent until it runs, for a
    /// run whose wake-up is given or that this thread's own hold defers:
    /// a run another thread asked under its hold waits for that hold, and
    /// this thread asks one of its own.
    #[inline]
    pub fn notify(self: &Arc<Self>) {
        if self.shared.inline && self.notify_owned() {
            return;
        }
        let mark = if HOLDING.get() == self.shared.pool {
            thread_mark()
        } else {
            ASKED
        };
        if run_wanted(&self.dirty, mark) {
            self.ask_run();
        }
    }

    /// Single-owner mode, on the owner's thread between the steps of its
    /// loop: the task's slot is marked runnable in the loop's ready line at
    /// once, as `Message::RunSlot` would mark it at the next take, with no
    /// `dirty` mark, no message, no lock and no wake-up (the owner is
    /// awake: it is the caller, and its next transport step runs the ready
    /// line). `false` falls through to the queue: another thread (it does
    /// not own the loop), the owner while it steps its loop (the loop is
    /// borrowed: a task's turn, a retirement), a link of another pool, or
    /// one not registered yet or registered under generation 0 (its run
    /// goes through `Message::Run`). A slot reused by a later generation is
    /// not this task's: nothing to run, as the message would find.
    #[inline]
    fn notify_owned(&self) -> bool {
        let packed = self.slot_gen.load(Ordering::Acquire);
        if packed == UNREGISTERED_GEN || (packed >> 32) == 0 {
            return false;
        }
        OWNED.with(|owned| {
            let Ok(mut owned) = owned.try_borrow_mut() else {
                return false;
            };
            match owned.as_mut() {
                Some(owned) if Arc::ptr_eq(&owned.shared, &self.shared) => {
                    owned.lp.run_slot(packed);
                    true
                }
                _ => false,
            }
        })
    }

    /// Queues a run of the task; `Shared::send` gives the wake-up, unless
    /// this thread holds it.
    fn ask_run(self: &Arc<Self>) {
        let packed = self.slot_gen.load(Ordering::Acquire);
        if packed != UNREGISTERED_GEN && (packed >> 32) != 0 {
            self.shared.send(Message::RunSlot(packed));
        } else {
            self.shared.send(Message::Run(self.clone()));
        }
    }

    /// The task found a lane towards the core full. The consumer of any
    /// such lane calls [`Link::consumed`] after it takes a value.
    pub fn owe(&self) {
        self.owed.store(true, Ordering::SeqCst);
    }

    /// The core took a value from a lane of this task.
    pub fn consumed(self: &Arc<Self>) {
        if self.owed.load(Ordering::SeqCst) && self.owed.swap(false, Ordering::SeqCst) {
            self.notify();
        }
    }

    pub fn is_finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }
}

enum Message {
    Register(Arc<Link>, Box<dyn Driven>),
    Run(Arc<Link>),
    RunSlot(u64),
    Stop,
    /// Leaves the loop as an unrecoverable poll error does.
    #[cfg(test)]
    Fail,
}

struct Shared {
    queue: Mutex<Vec<Message>>,
    /// Set under the lock by the push of a message, cleared under it by
    /// the take: without it the reactor's take skips the lock. A stale
    /// `false` (a push of another thread not yet seen) only defers the
    /// message to the next take, or to `sleep`, which reads the queue under
    /// the lock before it blocks.
    queued: AtomicBool,
    /// Set by the reactor before it blocks and checked by a producer after
    /// it published: one of the two always sees the other.
    sleeping: AtomicBool,
    waker: Waker,
    /// The pool of the thread: a producer that holds it (`HOLDING`)
    /// defers its own kicks to the end of its hold.
    pool: usize,
    /// A message was queued and its wake-up not given yet.
    owing: AtomicBool,
    /// The thread left its loop: nothing queued from now on is served.
    dead: AtomicBool,
    /// The single-owner loop's (`Link::notify_owned`), set at creation.
    inline: bool,
    /// Tests: the bound of the blocking wait in progress, `Some(None)` for
    /// one only an event ends.
    #[cfg(test)]
    blocked: Mutex<Option<Option<Duration>>>,
    /// Tests: the blocking waits so far (bound; ended by an event or a
    /// wake-up, otherwise by the bound), oldest first.
    #[cfg(test)]
    waits: Mutex<Vec<crate::wake::WaitRecord>>,
    /// Tests: the blocking waits so far that their bound ended (no event,
    /// no wake-up): the timed wake-ups of the thread.
    #[cfg(test)]
    timed_out: AtomicUsize,
    /// Tests: one-shot barrier pausing `Loop::run_ready` immediately before
    /// `CoreWakeHold` drops, to discriminate rest-flag vs batch-flush order.
    #[cfg(test)]
    pre_core_flush: Arc<Mutex<Option<super::FinishHold>>>,
}

impl Shared {
    fn new(waker: Waker, pool: usize) -> Self {
        Self {
            pool,
            queue: Mutex::new(Vec::new()),
            queued: AtomicBool::new(false),
            sleeping: AtomicBool::new(false),
            waker,
            owing: AtomicBool::new(false),
            dead: AtomicBool::new(false),
            inline: false,
            #[cfg(test)]
            blocked: Mutex::new(None),
            #[cfg(test)]
            waits: Mutex::new(Vec::new()),
            #[cfg(test)]
            timed_out: AtomicUsize::new(0),
            #[cfg(test)]
            pre_core_flush: Arc::new(Mutex::new(None)),
        }
    }

    /// The pool of the single-owner mode's (`Link::notify_owned`).
    fn new_inline(waker: Waker, pool: usize) -> Self {
        Self {
            inline: true,
            ..Self::new(waker, pool)
        }
    }

    fn send(&self, message: Message) {
        // Set before the push and on a poisoned lock too: the next take
        // locks and sees the message or the poison. Sequentially consistent:
        // `sleep` reads it after `sleeping` instead of taking the lock.
        match self.queue.lock() {
            Ok(mut queue) => {
                self.queued.store(true, Ordering::SeqCst);
                queue.push(message);
            }
            Err(_) => self.queued.store(true, Ordering::SeqCst),
        }
        self.owing.store(true, Ordering::SeqCst);
        // Checked after the push, as the thread sets it before its last
        // sweep: one of the two finds the message.
        if self.dead.load(Ordering::SeqCst) {
            self.abandon();
        } else if HOLDING.get() != self.pool {
            // Only the producer's own hold defers its wake-up, and the
            // release of that hold, later on this thread, pays it. A hold
            // of another thread never does: it may last as long as that
            // thread is held up, and the reactor waits for an event only.
            self.kick();
        }
    }

    /// Ends every task still waiting to be registered. A thread that left
    /// its loop serves nothing: a task handed to it is finished at once,
    /// so that its connection is refused instead of left without a driver.
    fn abandon(&self) {
        let messages = match self.queue.lock() {
            Ok(mut queue) => std::mem::take(&mut *queue),
            Err(_) => return,
        };
        for message in messages {
            if let Message::Register(link, task) = message {
                let _ = catch_unwind(AssertUnwindSafe(move || task.finish("reactor_unavailable")));
                link.finished.store(true, Ordering::SeqCst);
                link.wake.wake();
                #[cfg(test)]
                link.ended.store(true, Ordering::SeqCst);
            }
        }
    }

    fn kick(&self) {
        if self.owing.swap(false, Ordering::SeqCst) && self.sleeping.load(Ordering::SeqCst) {
            let _ = self.waker.wake();
        }
    }

    /// The reactor takes every message queued (`ReactorTake`) into `out`,
    /// reusing the backing allocation across passes. `false` when the lock is
    /// poisoned: the reactor then leaves its loop.
    fn take(&self, out: &mut Vec<Message>) -> bool {
        out.clear();
        if !self.queued.load(Ordering::Acquire) {
            return true;
        }
        match self.queue.lock() {
            Ok(mut queue) => {
                std::mem::swap(&mut *queue, out);
                self.queued.store(false, Ordering::Relaxed);
                true
            }
            Err(_) => false,
        }
    }

    /// The reactor blocks until an event, a wake-up or `deadline`, if it
    /// has one (`ReactorSleep`, `ReactorRecheck`, `ReactorPoll`,
    /// `ReactorAwake`). The time left is read after the recheck of the
    /// queue, whose lock may have been held meanwhile, immediately before
    /// the poll.
    fn sleep(
        &self,
        poll: &mut Poll,
        events: &mut Events,
        deadline: Option<Instant>,
        also: &dyn Fn() -> bool,
    ) -> io::Result<()> {
        self.sleeping.store(true, Ordering::SeqCst);
        // The queue's lock only when `queued` is set. A producer stores
        // `queued` (SeqCst, under the lock, before its push) and then reads
        // `sleeping` (SeqCst, in `kick`); this thread stores `sleeping` and
        // then reads `queued`: in their single total order one of the two
        // sees the other. Read clear, the producer's store comes after this
        // read, its `kick` reads `sleeping` set and writes the waker, and
        // the poll returns at once. Read set, the lock is taken and the
        // queue read under it, as before. The owner clears `queued` only
        // under the lock as it empties the queue (`take`).
        let pending = (self.queued.load(Ordering::SeqCst)
            && self.queue.lock().map_or(true, |queue| !queue.is_empty()))
            || also();
        let timeout = if pending {
            Some(Duration::ZERO)
        } else {
            deadline.map(|at| at.saturating_duration_since(Instant::now()))
        };
        #[cfg(test)]
        let bound = (timeout != Some(Duration::ZERO)).then_some(timeout);
        #[cfg(test)]
        self.record_blocked(bound);
        let polled = poll.poll(events, timeout);
        self.sleeping.store(false, Ordering::SeqCst);
        #[cfg(test)]
        self.record_woken(bound, events);
        polled
    }

    /// Tests: the wait about to block, if it blocks (`bound` is `None` for
    /// a poll that does not).
    #[cfg(test)]
    fn record_blocked(&self, bound: Option<Option<Duration>>) {
        if bound.is_some() {
            *self.blocked.lock().unwrap_or_else(|e| e.into_inner()) = bound;
        }
    }

    /// Tests: the blocking wait ended; an event or a wake-up ended it when
    /// the poll reported one.
    #[cfg(test)]
    fn record_woken(&self, bound: Option<Option<Duration>>, events: &Events) {
        let Some(bound) = bound else {
            return;
        };
        *self.blocked.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if events.is_empty() {
            self.timed_out.fetch_add(1, Ordering::SeqCst);
        }
        let mut waits = self.waits.lock().unwrap_or_else(|e| e.into_inner());
        if waits.len() == 64 {
            waits.remove(0);
        }
        waits.push(crate::wake::WaitRecord {
            thread: thread::current().name().map(str::to_owned),
            bound,
            signalled: !events.is_empty(),
        });
    }

    /// A poll that does not block: `sleeping` stays clear, so a producer
    /// writes no eventfd for it (single-owner mode).
    fn poll_now(&self, poll: &mut Poll, events: &mut Events) -> io::Result<()> {
        poll.poll(events, Some(Duration::ZERO))
    }

    /// Interrupts the owner's poll if it sleeps (single-owner mode).
    fn alert(&self) {
        if self.sleeping.load(Ordering::SeqCst) {
            let _ = self.waker.wake();
        }
    }

    /// The pass of a holder is over (`ProducerRelease`): it pays the
    /// debts its sends left, after them on its own thread.
    fn release(&self) {
        self.kick();
    }

    /// The thread left its loop: mark dead, then abandon remaining registrations.
    fn leave(&self) {
        self.dead.store(true, Ordering::SeqCst);
        self.abandon();
    }

    /// The pool is dropped: tell the thread to stop and wake it unconditionally.
    fn stop(&self) {
        self.send(Message::Stop);
        let _ = self.waker.wake();
    }
}

thread_local! {
    /// The pool whose wake-ups this thread holds (`Reactors::hold`), 0 for
    /// none: a hold defers the kicks of its own thread only.
    static HOLDING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The identities of the pools; 0 is no pool.
static POOLS: AtomicUsize = AtomicUsize::new(1);

/// `Link::dirty` of a run whose wake-up its thread gave after the push.
const ASKED: u64 = 1;

/// `Link::notify`'s side of `dirty`: whether the calling thread, asking
/// under `mark`, queues a run. A run asked with its wake-up given
/// (`ASKED`) or under this thread's own hold coalesces; one another
/// thread asked under its hold waits for that hold, so this thread asks
/// one of its own.
#[inline]
fn run_wanted(dirty: &SyncAtomicU64, mark: u64) -> bool {
    // The publication rule of `Wake::wake`, enforced here and by the
    // reactor's fence after it cleared the mark (`run_taken`): for every
    // publication P made for the task before this call and every sleep of
    // the reactor preceded by the run that follows its last take, either
    // this fence comes first and that run reads P, or the reactor's comes
    // first and the load below reads the mark cleared or set again after
    // it: a run is queued, and the reactor does not sleep for good.
    publication_fence();
    let mut seen = dirty.load(Ordering::Relaxed);
    if seen == 0 {
        // After the fence: acquire-release suffices for the claim.
        match dirty.compare_exchange(0, mark, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(now) => seen = now,
        }
    }
    seen != ASKED && seen != mark
}

/// The reactor took the asked run of a task, which it runs next: the next
/// `Link::notify` asks another.
#[inline]
fn run_taken(dirty: &SyncAtomicU64) {
    // Relaxed: the fence that follows orders it (`run_wanted`).
    dirty.store(0, Ordering::Relaxed);
    publication_fence();
}

thread_local! {
    /// This thread's mark in `Link::dirty`, 0 until it is first needed.
    static MARK: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The marks of the threads that ask runs under a hold, after `ASKED`.
static MARKS: AtomicU64 = AtomicU64::new(ASKED + 1);

/// This thread's mark in `Link::dirty`: a run it asked under its hold.
fn thread_mark() -> u64 {
    MARK.with(|mark| {
        if mark.get() == 0 {
            mark.set(MARKS.fetch_add(1, Ordering::Relaxed));
        }
        mark.get()
    })
}

/// While it lives, the messages this thread sends to the reactors of the
/// pool are queued without a wake-up; the sends of other threads wake as
/// usual. Dropping it wakes each reactor that was sent something meanwhile
/// and sleeps (`Shared::release`); one that is awake takes its messages as
/// usual, before it sleeps (`Shared::sleep`). It stays on the thread that
/// took it.
pub(crate) struct Held<'a> {
    pool: &'a Reactors,
    /// The hold this one nests in, restored when it ends.
    outer: usize,
    _thread: std::marker::PhantomData<*const ()>,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        HOLDING.set(self.outer);
        for (shared, _) in &self.pool.threads {
            shared.release();
        }
    }
}

struct Entry {
    link: Arc<Link>,
    task: Box<dyn Driven>,
    descriptor: RawFd,
    generation: u32,
    /// Per-loop registration epoch guarding `(slot, epoch)` queue entries
    /// against slot reuse when a promoted task leaves a stale entry in the
    /// ordinary ready queue. Drawn from `Loop::next_epoch` with the due
    /// tickets; the counter never wraps (`Loop::renumber`), so no current
    /// epoch or ticket equals one a stale queue entry still holds.
    slot_epoch: u64,
    /// Cached `task.may_hold_core_wakes()`, read once at registration to avoid
    /// dynamic dispatch per task in `Loop::run_ready`.
    may_hold: bool,
    /// Whether `(slot, slot_epoch)` is currently present in `Loop::ready`.
    in_ready: bool,
    /// The ticket of the task's occurrence in `Loop::due`, 0 for none. Each
    /// promotion of a reached deadline draws a fresh one from the loop's
    /// counter, and a run from either queue services the timer and clears
    /// it: an older `(slot, ticket)` left in `Loop::due` is then stale, so a
    /// continuation never inherits a deadline place it already used.
    due_ticket: u64,
    /// Whether the task needs a run; cleared when it begins executing so a
    /// stale copy remaining in `Loop::ready` after promotion is skipped in O(1).
    run_needed: bool,
    /// The deadline the last turn reported (`Turn::deadline`), armed in
    /// `Loop::deadlines` when it changed.
    deadline: Option<Instant>,
}

/// A fixed set of reactor threads. Tasks are spread over them in
/// registration order and stay on their thread for life.
pub struct Reactors {
    threads: Vec<(Arc<Shared>, Option<JoinHandle<()>>)>,
    next: AtomicUsize,
    /// The identity its threads carry (`Shared::pool`).
    id: usize,
}

impl Reactors {
    pub fn new(threads: usize) -> io::Result<Self> {
        Self::start(threads, None, &mut Vec::new())
    }

    /// Starts the pool; `fail_at` makes the start of that worker fail as a
    /// refused poll would, and `started` gets each worker that ran.
    fn start(
        threads: usize,
        fail_at: Option<usize>,
        observed: &mut Vec<Arc<Shared>>,
    ) -> io::Result<Self> {
        // The pool exists before its first worker: a worker that cannot
        // start drops it, and its `Drop` stops and joins those that did.
        let mut pool = Self {
            threads: Vec::with_capacity(threads.max(1)),
            next: AtomicUsize::new(0),
            id: POOLS.fetch_add(1, Ordering::Relaxed),
        };
        for index in 0..threads.max(1) {
            if fail_at == Some(index) {
                return Err(io::Error::other("reactor start refused"));
            }
            let poll = Poll::new()?;
            let shared = Arc::new(Shared::new(Waker::new(poll.registry(), WAKER)?, pool.id));
            let worker = shared.clone();
            let handle = thread::Builder::new()
                .name(format!("mqttiumd-io-{index}"))
                .spawn(move || {
                    run(poll, &worker);
                    worker.leave();
                })?;
            observed.push(shared.clone());
            pool.threads.push((shared, Some(handle)));
        }
        Ok(pool)
    }

    /// The pool of the process. A pool that could not be started is an
    /// error every caller sees, never a panic.
    pub fn shared() -> io::Result<&'static Self> {
        static SHARED: OnceLock<Result<Reactors, io::ErrorKind>> = OnceLock::new();
        SHARED
            .get_or_init(|| {
                if inline_configured() {
                    return Self::new_inline().map_err(|error| error.kind());
                }
                Self::new(threads()).map_err(|error| error.kind())
            })
            .as_ref()
            .map_err(|kind| io::Error::from(*kind))
    }

    /// The pool of the single-owner mode: one queue and no thread. Its
    /// poll waits in `INLINE_POLL` for the owner (`install_inline`).
    fn new_inline() -> io::Result<Self> {
        let poll = Poll::new()?;
        let id = POOLS.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(Shared::new_inline(Waker::new(poll.registry(), WAKER)?, id));
        *INLINE_POLL
            .lock()
            .map_err(|_| io::Error::other("single-owner poll lock"))? = Some(poll);
        Ok(Self {
            threads: vec![(shared, None)],
            next: AtomicUsize::new(0),
            id,
        })
    }

    /// Creates the link of a task before the task itself exists, so that
    /// the task's lanes can carry it.
    pub(crate) fn link(&self, wake: Wake) -> Arc<Link> {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.threads.len();
        Arc::new(Link {
            shared: self.threads[index].0.clone(),
            wake,
            slot_gen: AtomicU64::new(UNREGISTERED_GEN),
            dirty: SyncAtomicU64::new(0),
            owed: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            #[cfg(test)]
            runs: AtomicU64::new(0),
            #[cfg(test)]
            gate: NEW_LINK_GATE.with(|gate| gate.borrow().clone()),
            #[cfg(test)]
            ended: AtomicBool::new(false),
        })
    }

    /// Defers the wake-ups of this thread's sends to the pool until the
    /// guard drops (`ProducerHold`).
    pub(crate) fn hold(&self) -> Held<'_> {
        Held {
            pool: self,
            outer: HOLDING.replace(self.id),
            _thread: std::marker::PhantomData,
        }
    }

    pub(crate) fn register(&self, link: &Arc<Link>, task: Box<dyn Driven>) {
        link.shared.send(Message::Register(link.clone(), task));
    }
}

impl Drop for Reactors {
    fn drop(&mut self) {
        for (shared, _) in &self.threads {
            shared.stop();
        }
        for (_, handle) in &mut self.threads {
            if let Some(handle) = handle.take() {
                let _ = handle.join();
            }
        }
    }
}

fn retire(poll: &Poll, entry: Entry, code: &'static str) {
    let _ = poll.registry().deregister(&mut SourceFd(&entry.descriptor));
    entry
        .link
        .slot_gen
        .store(UNREGISTERED_GEN, Ordering::SeqCst);
    let task = entry.task;
    #[cfg(feature = "model-trace")]
    let run = task.trace_run();
    // The coordinator's `closing` as this thread read it before the task
    // ended: a read of `true` follows the coordinator's store.
    #[cfg(feature = "model-trace")]
    let family = task.family_core().map(|core| {
        let closing = core.is_closing();
        (core, closing)
    });
    #[cfg(test)]
    let planted = task.planted_finished_first();
    #[cfg(test)]
    let hold = task.finish_hold();
    #[cfg(test)]
    if planted {
        entry.link.finished.store(true, Ordering::SeqCst);
        #[cfg(feature = "model-trace")]
        finished_record(run);
    }
    let _ = catch_unwind(AssertUnwindSafe(move || task.finish(code)));
    #[cfg(test)]
    if let Some((reached, release)) = hold {
        let _ = reached.send(());
        let _ = release.recv();
    }
    entry.link.finished.store(true, Ordering::SeqCst);
    #[cfg(feature = "model-trace")]
    {
        #[cfg(test)]
        let early = planted;
        #[cfg(not(test))]
        let early = false;
        if !early {
            finished_record(run);
        }
        if run != 0 {
            crate::model_trace::hand_over(run);
        }
        if let Some((core, closing)) = family {
            core.trace_retired(closing);
            core.hand_over_family();
        }
    }
    // The terminal facts were published before the flag; the core reads
    // the flag outside any lane.
    entry.link.wake.wake();
    #[cfg(test)]
    entry.link.ended.store(true, Ordering::SeqCst);
}

/// Handles one control message on the reactor thread. Returns `false` when the
/// loop should exit (`Stop` or `Fail`).
fn apply_message(
    message: Message,
    poll: &Poll,
    slots: &mut Vec<Option<Entry>>,
    free: &mut Vec<usize>,
    ready: &mut VecDeque<(usize, u64)>,
    next_gen: &mut u32,
    next_epoch: &mut u64,
) -> bool {
    match message {
        Message::Register(link, task) => {
            let descriptor = task.descriptor();
            let may_hold = task.may_hold_core_wakes();
            let priority = task.wants_priority_events();
            let slot = free.pop().unwrap_or_else(|| {
                slots.push(None);
                slots.len() - 1
            });
            let generation = if *next_gen != 0 && slot < u32::MAX as usize {
                let g = *next_gen;
                // Saturate to 0 rather than wrapping back to 1: generation 0
                // routes wakes through `Message::Run(Arc<Link>)` (`Arc::ptr_eq`),
                // so a stale `RunSlot` can never alias a replacement connection.
                *next_gen = g.checked_add(1).unwrap_or(0);
                g
            } else {
                0
            };
            // `Loop::take` renumbers before the counter reaches its last
            // value: it never wraps.
            let slot_epoch = *next_epoch;
            *next_epoch = slot_epoch + 1;
            let mut entry = Entry {
                link,
                task,
                descriptor,
                generation,
                slot_epoch,
                may_hold,
                in_ready: true,
                due_ticket: 0,
                run_needed: true,
                deadline: None,
            };
            if poll
                .registry()
                .register(
                    &mut SourceFd(&descriptor),
                    Token(slot),
                    registration_interest(priority),
                )
                .is_err()
            {
                free.push(slot);
                entry.descriptor = descriptor;
                retire(poll, entry, "reactor_registration");
                return true;
            }
            let packed = (u64::from(generation) << 32) | (slot as u64);
            #[cfg(test)]
            entry.link.mark_busy();
            entry.link.slot_gen.store(packed, Ordering::SeqCst);
            slots[slot] = Some(entry);
            ready.push_back((slot, slot_epoch));
        }
        Message::Run(link) => {
            #[cfg(test)]
            if link.slot_gen.load(Ordering::SeqCst) != UNREGISTERED_GEN {
                link.mark_busy();
            }
            run_taken(&link.dirty);
            let packed = link.slot_gen.load(Ordering::SeqCst);
            if packed != UNREGISTERED_GEN {
                let raw_slot = (packed as u32) as usize;
                if let Some(Some(entry)) = slots.get_mut(raw_slot)
                    && Arc::ptr_eq(&entry.link, &link)
                {
                    entry.run_needed = true;
                    if !entry.in_ready {
                        entry.in_ready = true;
                        ready.push_back((raw_slot, entry.slot_epoch));
                    }
                }
            }
        }
        Message::RunSlot(packed) => {
            if let Some(entry) = Loop::runnable_slot(slots, ready, packed) {
                run_taken(&entry.link.dirty);
            }
        }
        #[cfg(test)]
        Message::Fail => {
            for entry in slots.drain(..).flatten() {
                retire(poll, entry, "reactor_poll");
            }
            return false;
        }
        Message::Stop => {
            for entry in slots.drain(..).flatten() {
                retire(poll, entry, "cancelled");
            }
            return false;
        }
    }
    true
}

/// The state of one reactor loop: what a reactor thread owns, or, in the
/// single-owner mode (`--io-threads 0`), what the coordinator thread owns
/// (`install_inline`). Both run the same steps: take the queued messages,
/// run the ready tasks, wait for readiness and queue what it reported.
struct Loop {
    poll: Poll,
    events: Events,
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    /// Ordinary ready tasks in FIFO order.
    ready: VecDeque<(usize, u64)>,
    /// Due-deadline tasks in earliest-first FIFO order, as `(slot, ticket)`
    /// (`Entry::due_ticket`); bounded ahead of `ready` by `DUE_SHARE` so
    /// successive due cohorts cannot starve ordinary work.
    due: VecDeque<(usize, u64)>,
    due_streak: usize,
    messages: Vec<Message>,
    next_gen: u32,
    next_epoch: u64,
    // Reusable scratch read/batch buffers shared across all tasks of this
    // loop so idle connections hold zero I/O buffer RAM.
    scratch: super::ReactorScratch,
    /// The deadlines the tasks reported, earliest first, with their slots.
    /// One is current while its slot's task still reports it; the others
    /// are dropped when they come first (`Loop::current`) or when they
    /// outnumber the current ones (`Loop::arm`).
    deadlines: BinaryHeap<Reverse<(Instant, usize)>>,
    /// The tasks that report a deadline.
    armed: usize,
    /// The start of the single-owner pass whose budget a drive found spent:
    /// the later drives of that pass run no task (SO6).
    spent_pass: Option<Instant>,
    /// Tests: one-shot barrier shared with `Shared::pre_core_flush`.
    #[cfg(test)]
    pre_core_flush: Option<Arc<Mutex<Option<super::FinishHold>>>>,
}

/// The bound of one inline pass over the ready tasks: it stops before the
/// next task once either is spent, so that a busy peer delays neither a
/// quiet one (it is served on the next pass, after the coordinator's own
/// step and its timers) nor a deadline by more than one pass.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Budget {
    pub time: Duration,
    pub bytes: u64,
}

#[cfg(test)]
fn commit_run(link: &Link, queued: bool, idle: bool) {
    // Only this thread runs the task: a load and a store suffice.
    let runs = (link.runs.load(Ordering::SeqCst) >> 2) + 1;
    let busy = u64::from(queued) << 1;
    let idle = u64::from(idle && !queued);
    link.runs.store(runs << 2 | busy | idle, Ordering::SeqCst);
}

#[cfg(test)]
fn commit_deferred_runs(deferred: &mut Vec<(Arc<Link>, bool, bool)>) {
    for (link, queued, idle) in deferred.drain(..) {
        commit_run(&link, queued, idle);
    }
}

impl Loop {
    /// The task of `packed` (`Link::slot_gen`) is marked runnable and put
    /// in `ready` unless it is there: `None` when the slot holds no task
    /// of that generation (generation 0 never matches).
    #[inline]
    fn runnable_slot<'a>(
        slots: &'a mut [Option<Entry>],
        ready: &mut VecDeque<(usize, u64)>,
        packed: u64,
    ) -> Option<&'a mut Entry> {
        let generation = (packed >> 32) as u32;
        let raw_slot = (packed as u32) as usize;
        let entry = slots.get_mut(raw_slot)?.as_mut()?;
        if generation == 0 || entry.generation != generation {
            return None;
        }
        #[cfg(test)]
        entry.link.mark_busy();
        entry.run_needed = true;
        if !entry.in_ready {
            entry.in_ready = true;
            ready.push_back((raw_slot, entry.slot_epoch));
        }
        Some(entry)
    }

    /// A run of the task of `packed` asked by the owner itself
    /// (`Link::notify_owned`).
    #[inline]
    fn run_slot(&mut self, packed: u64) {
        let _ = Self::runnable_slot(&mut self.slots, &mut self.ready, packed);
    }

    fn new(poll: Poll) -> Self {
        Self {
            poll,
            events: Events::with_capacity(1024),
            slots: Vec::new(),
            free: Vec::new(),
            ready: VecDeque::new(),
            due: VecDeque::new(),
            due_streak: 0,
            messages: Vec::with_capacity(64),
            next_gen: 1,
            next_epoch: 1,
            scratch: super::ReactorScratch::new(),
            deadlines: BinaryHeap::new(),
            armed: 0,
            spent_pass: None,
            #[cfg(test)]
            pre_core_flush: None,
        }
    }

    fn prune_front(ready: &mut VecDeque<(usize, u64)>, slots: &mut [Option<Entry>]) {
        while let Some(&(slot, epoch)) = ready.front() {
            let live = slots
                .get_mut(slot)
                .and_then(Option::as_mut)
                .filter(|e| e.slot_epoch == epoch);
            match live {
                Some(entry) if entry.run_needed => break,
                Some(entry) => {
                    entry.in_ready = false;
                    ready.pop_front();
                }
                None => {
                    ready.pop_front();
                }
            }
        }
    }

    /// Drops the stale tickets at the front of `due`. A current ticket
    /// implies a run owed: it is issued with one and cleared by every run.
    fn prune_due_front(due: &mut VecDeque<(usize, u64)>, slots: &[Option<Entry>]) {
        while let Some(&(slot, ticket)) = due.front() {
            if Self::due_current(slots, slot, ticket) {
                break;
            }
            due.pop_front();
        }
    }

    fn due_current(slots: &[Option<Entry>], slot: usize, ticket: u64) -> bool {
        slots
            .get(slot)
            .and_then(Option::as_ref)
            .is_some_and(|e| e.due_ticket == ticket)
    }

    /// A fresh due ticket from the epoch counter.
    fn issue_ticket(&mut self) -> u64 {
        if self.next_epoch == u64::MAX {
            self.renumber();
        }
        let ticket = self.next_epoch;
        self.next_epoch = ticket + 1;
        ticket
    }

    /// The epoch counter is exhausted: drops every stale queue entry, then
    /// gives the live tasks and their queue entries fresh epochs and tickets
    /// from 1, so that the counter restarts with no value a remaining entry
    /// could alias. Runs between passes only (registration, promotion),
    /// never while `run_ready` holds a popped entry.
    #[cold]
    #[inline(never)]
    fn renumber(&mut self) {
        let slots = &mut self.slots;
        self.ready.retain(|&(slot, epoch)| {
            slots
                .get(slot)
                .and_then(Option::as_ref)
                .is_some_and(|e| e.slot_epoch == epoch)
        });
        self.due
            .retain(|&(slot, ticket)| Self::due_current(slots, slot, ticket));
        let mut next = 1u64;
        for entry in slots.iter_mut().flatten() {
            entry.slot_epoch = next;
            next += 1;
            if entry.due_ticket != 0 {
                entry.due_ticket = next;
                next += 1;
            }
        }
        for (slot, epoch) in &mut self.ready {
            if let Some(Some(entry)) = slots.get(*slot) {
                *epoch = entry.slot_epoch;
            }
        }
        for (slot, ticket) in &mut self.due {
            if let Some(Some(entry)) = slots.get(*slot) {
                *ticket = entry.due_ticket;
            }
        }
        self.next_epoch = next;
    }

    fn has_runnable(&mut self) -> bool {
        Self::prune_due_front(&mut self.due, &self.slots);
        Self::prune_front(&mut self.ready, &mut self.slots);
        !self.due.is_empty() || !self.ready.is_empty()
    }

    fn has_runnable_readonly(&self) -> bool {
        let is_live = |&(slot, epoch): &(usize, u64)| {
            self.slots
                .get(slot)
                .and_then(Option::as_ref)
                .is_some_and(|e| e.slot_epoch == epoch && e.run_needed)
        };
        self.due
            .iter()
            .any(|&(slot, ticket)| Self::due_current(&self.slots, slot, ticket))
            || self.ready.iter().any(is_live)
    }

    #[inline]
    fn pop_next(&mut self) -> Option<(usize, u64, bool, usize)> {
        if self.due.is_empty() {
            self.due_streak = 0;
            return self.ready.pop_front().map(|(s, e)| (s, e, false, 0));
        }
        self.pop_next_with_due()
    }

    #[inline(never)]
    fn pop_next_with_due(&mut self) -> Option<(usize, u64, bool, usize)> {
        Self::prune_due_front(&mut self.due, &self.slots);
        Self::prune_front(&mut self.ready, &mut self.slots);
        let take_due = match (!self.due.is_empty(), !self.ready.is_empty()) {
            (true, false) => true,
            (false, true) => false,
            (false, false) => return None,
            (true, true) => self.due_streak < DUE_SHARE,
        };
        let prev_streak = self.due_streak;
        if take_due {
            self.due_streak = self.due_streak.saturating_add(1);
            self.due.pop_front().map(|(s, e)| (s, e, true, prev_streak))
        } else {
            self.due_streak = 0;
            self.ready
                .pop_front()
                .map(|(s, e)| (s, e, false, prev_streak))
        }
    }

    #[cfg(test)]
    fn pause_before_core_flush(&self) {
        let hold = self
            .pre_core_flush
            .as_ref()
            .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).take());
        if let Some((reached, release)) = hold {
            let _ = reached.send(());
            let _ = release.recv();
        }
    }

    /// Applies the queued messages. `false`: the loop ends.
    fn take(&mut self, shared: &Shared) -> bool {
        if !shared.take(&mut self.messages) {
            return false;
        }
        let mut messages = std::mem::take(&mut self.messages);
        for message in messages.drain(..) {
            if self.next_epoch == u64::MAX {
                self.renumber();
            }
            if !apply_message(
                message,
                &self.poll,
                &mut self.slots,
                &mut self.free,
                &mut self.ready,
                &mut self.next_gen,
                &mut self.next_epoch,
            ) {
                return false;
            }
        }
        self.messages = messages;
        true
    }

    /// Runs the ready tasks, each up to `TURNS` turns; with a budget, stops
    /// before the next task once it is spent and leaves it first in line.
    /// Returns whether a task ran.
    fn run_ready(&mut self, budget: Option<(Budget, Instant, u64)>) -> (bool, bool) {
        if self.due.is_empty() && self.ready.is_empty() {
            return (false, false);
        }
        let pass = budget.map_or_else(Instant::now, |(_, at, _)| at);
        let start = budget;
        let mut ran = false;
        let mut spent = false;
        let mut tasks = 0usize;
        if start.is_some() && self.spent_pass == Some(pass) {
            return (false, true);
        }
        // Coalesce reactor -> coordinator ReadyQueue pushes and Wake signals
        // lazily starting on the first task that may hold wakes when another
        // task follows in the pass; pure-TLS and single-task passes never
        // activate the hold. The single owner's budgeted pass holds them as
        // a reactor thread's does: the coordinator reads them only after the
        // pass, which flushes them when it ends or yields.
        let mut core_hold: Option<super::CoreWakeHold> = None;
        #[cfg(test)]
        let mut deferred_runs: Vec<(Arc<Link>, bool, bool)> = Vec::new();
        while let Some((slot, epoch, from_due, prev_due_streak)) = self.pop_next() {
            let entry_may_hold = {
                let Some(entry) = self.slots.get_mut(slot).and_then(Option::as_mut) else {
                    continue;
                };
                // From `due`, `epoch` is the occurrence's ticket; a current
                // one implies a run owed.
                if from_due {
                    if entry.due_ticket != epoch {
                        continue;
                    }
                } else if entry.slot_epoch != epoch {
                    continue;
                } else if !entry.run_needed {
                    entry.in_ready = false;
                    continue;
                }
                // The pass budget is checked between tasks: inline checks bytes
                // always and the clock every fourth task; a threaded pass also
                // checks `BURST_TIME` every fourth task so a batch of settled
                // tasks yields leaving the next slot first, flushes held
                // coordinator wakes, and serves due timers instead of draining
                // the whole queue.
                if ran {
                    let yield_pass = match start {
                        Some((budget, at, bytes)) => {
                            moved_bytes().wrapping_sub(bytes) >= budget.bytes
                                || (tasks.is_multiple_of(4) && at.elapsed() >= budget.time)
                        }
                        None => tasks.is_multiple_of(4) && pass.elapsed() >= BURST_TIME,
                    };
                    if yield_pass {
                        self.due_streak = prev_due_streak;
                        if from_due {
                            self.due.push_front((slot, epoch));
                        } else {
                            self.ready.push_front((slot, epoch));
                        }
                        spent = true;
                        break;
                    }
                }
                // This run services the timer whichever queue it came from:
                // the due occurrence, if any, is spent.
                entry.due_ticket = 0;
                if !from_due {
                    entry.in_ready = false;
                }
                // Kept for its gate: its link stays busy until the run it gets
                // once the gate opens.
                #[cfg(test)]
                if entry
                    .link
                    .gate
                    .as_ref()
                    .is_some_and(|gate| gate.defer(&entry.link))
                {
                    entry.run_needed = false;
                    continue;
                }
                entry.run_needed = false;
                entry.may_hold
            };
            tasks += 1;
            ran = true;
            let may_hold = if entry_may_hold {
                if core_hold.is_none()
                    && (!self.due.is_empty() || !self.ready.is_empty())
                    && self.has_runnable()
                {
                    core_hold = Some(super::hold_core_wakes());
                }
                core_hold.is_some()
            } else {
                if let Some(hold) = core_hold.take() {
                    drop(hold);
                    #[cfg(test)]
                    commit_deferred_runs(&mut deferred_runs);
                }
                false
            };
            let Some(entry) = self.slots.get_mut(slot).and_then(Option::as_mut) else {
                continue;
            };
            let reported = entry.deadline;
            let mut ended = None;
            let mut yielded = false;
            #[cfg(test)]
            let mut idle = false;
            let scratch = &mut self.scratch;
            for turn in 0..TURNS {
                // A panic ends one connection, not every task of the thread.
                let outcome = catch_unwind(AssertUnwindSafe(|| entry.task.turn(scratch)))
                    .unwrap_or(Err("task_panicked"));
                match outcome {
                    Ok(done) => {
                        entry.deadline = done.deadline;
                        #[cfg(test)]
                        {
                            idle = (!done.progress || done.settled) && done.deadline.is_none();
                        }
                        if !done.progress || done.settled {
                            break;
                        }
                        if turn + 1 == TURNS
                            || ((turn > 0 || start.is_none()) && pass.elapsed() >= BURST_TIME)
                        {
                            yielded = true;
                            spent |= start.is_some() && turn + 1 != TURNS;
                            break;
                        }
                        if let Some((budget, at, bytes)) = start
                            && (moved_bytes().wrapping_sub(bytes) >= budget.bytes
                                || (turn > 0 && at.elapsed() >= budget.time))
                        {
                            yielded = true;
                            spent = true;
                            break;
                        }
                        // A held task that did not settle on its first turn is
                        // entering a multi-turn burst (or retrying a read):
                        // flush earlier held publications before continuing.
                        if may_hold && turn == 0 {
                            super::flush_core_wakes();
                            #[cfg(test)]
                            commit_deferred_runs(&mut deferred_runs);
                        }
                    }
                    Err(code) => {
                        ended = Some(code);
                        break;
                    }
                }
            }
            if let Some(code) = ended {
                // A task that ended publishes terminal facts: an input.
                note_read(1);
                if reported.is_some() {
                    self.armed -= 1;
                }
                if let Some(hold) = core_hold.take() {
                    drop(hold);
                    #[cfg(test)]
                    commit_deferred_runs(&mut deferred_runs);
                }
                if let Some(entry) = self.slots[slot].take() {
                    retire(&self.poll, entry, code);
                }
                self.free.push(slot);
                continue;
            }
            if yielded {
                entry.run_needed = true;
            }
            let deadline = entry.deadline;
            self.arm(slot, reported, deadline);
            #[cfg(test)]
            {
                let entry = self.slots[slot].as_ref().expect("the task ran above");
                if may_hold {
                    // Defer test-visible rest until strictly after the batch
                    // flush publishes ReadyQueue IDs and coordinator Wake.
                    deferred_runs.push((Arc::clone(&entry.link), entry.run_needed, idle));
                } else {
                    commit_run(&entry.link, entry.run_needed, idle);
                }
            }
            if yielded {
                if let Some(Some(entry)) = self.slots.get_mut(slot)
                    && !entry.in_ready
                {
                    entry.in_ready = true;
                    self.ready.push_back((slot, entry.slot_epoch));
                }
                // Messages and readiness of other tasks are taken between
                // the bounded bursts of a busy one.
                break;
            }
        }
        #[cfg(test)]
        if core_hold.is_some() {
            self.pause_before_core_flush();
        }
        drop(core_hold);
        #[cfg(test)]
        commit_deferred_runs(&mut deferred_runs);
        if spent && start.is_some() {
            self.spent_pass = Some(pass);
        }
        (ran, spent)
    }

    /// The task of `slot` reported `deadline` after `before`: a deadline
    /// that changed is armed. Superseded ones stay in the heap until they
    /// come first, or until they outnumber the current ones, which then
    /// replace the heap: it never holds more than about twice as many
    /// deadlines as the tasks that report one.
    #[inline]
    fn arm(&mut self, slot: usize, before: Option<Instant>, deadline: Option<Instant>) {
        if before == deadline {
            return;
        }
        self.arm_changed(slot, before, deadline);
    }

    #[inline(never)]
    fn arm_changed(&mut self, slot: usize, before: Option<Instant>, deadline: Option<Instant>) {
        match (before.is_some(), deadline.is_some()) {
            (false, true) => self.armed += 1,
            (true, false) => self.armed -= 1,
            _ => {}
        }
        let Some(at) = deadline else {
            return;
        };
        if self.deadlines.len() >= 2 * self.armed + 64 {
            self.deadlines = self
                .slots
                .iter()
                .enumerate()
                .filter_map(|(slot, entry)| Some(Reverse((entry.as_ref()?.deadline?, slot))))
                .collect();
        } else {
            self.deadlines.push(Reverse((at, slot)));
        }
    }

    /// Whether the task of `slot` still reports `at`.
    fn current(&self, slot: usize, at: Instant) -> bool {
        self.slots
            .get(slot)
            .and_then(Option::as_ref)
            .is_some_and(|entry| entry.deadline == Some(at))
    }

    /// The earliest deadline a task still reports, the superseded ones
    /// before it dropped.
    fn next_deadline(&mut self) -> Option<Instant> {
        while let Some(&Reverse((at, slot))) = self.deadlines.peek() {
            if self.current(slot, at) {
                return Some(at);
            }
            self.deadlines.pop();
        }
        None
    }

    /// Until when the loop may wait for readiness: the earliest deadline
    /// of its tasks (now while a task is ready), or `None` when only an
    /// event can give it work (readiness, a message, a wake-up).
    fn deadline(&mut self) -> Option<Instant> {
        if (!self.due.is_empty() || !self.ready.is_empty()) && self.has_runnable() {
            Some(Instant::now())
        } else {
            self.next_deadline()
        }
    }

    /// Waits until `deadline`, or for an event only with `None` (no wait
    /// when a message is queued or `also` holds), then queues the tasks the
    /// poll reported and those whose deadline it reached. `false`: the loop
    /// ends.
    fn wait(
        &mut self,
        shared: &Shared,
        deadline: Option<Instant>,
        also: &dyn Fn() -> bool,
    ) -> bool {
        self.wait_with(shared, Some(deadline), also).is_some()
    }

    /// `wait` with `Some(deadline)`, or with `None` a poll that does not
    /// block and does not advertise sleep (`Shared::poll_now`).
    fn wait_with(
        &mut self,
        shared: &Shared,
        deadline: Option<Option<Instant>>,
        also: &dyn Fn() -> bool,
    ) -> Option<Instant> {
        #[cfg(any(test, debug_assertions))]
        debug_assert!(
            !super::has_held_core_wakes(),
            "reactor entered wait_with while holding coordinator wakes"
        );
        let polled = match deadline {
            Some(deadline) => shared.sleep(&mut self.poll, &mut self.events, deadline, also),
            None => shared.poll_now(&mut self.poll, &mut self.events),
        };
        #[cfg(test)]
        let polled = if FAIL_POLL.with(|fail| fail.replace(false)) {
            Err(io::Error::other("injected poll failure"))
        } else {
            polled
        };
        if let Err(error) = polled
            && error.kind() != io::ErrorKind::Interrupted
        {
            for entry in self.slots.drain(..).flatten() {
                retire(&self.poll, entry, "reactor_poll");
            }
            // No index outlives the slots it named.
            self.free.clear();
            self.ready.clear();
            self.due.clear();
            self.due_streak = 0;
            self.deadlines.clear();
            self.armed = 0;
            return None;
        }
        // The one clock reading after the poll serves the deadlines and the
        // caller (the single-owner pass).
        let now = Instant::now();
        for event in &self.events {
            let slot = event.token().0;
            if let Some(Some(entry)) = self.slots.get_mut(slot) {
                if event.is_readable()
                    || event.is_read_closed()
                    || event.is_error()
                    || event.is_priority()
                {
                    entry.task.readable(
                        event.is_read_closed() || event.is_error() || event.is_priority(),
                    );
                }
                if event.is_read_closed() {
                    entry.task.input_closed();
                }
                #[cfg(test)]
                entry.link.mark_busy();
                entry.run_needed = true;
                if !entry.in_ready {
                    entry.in_ready = true;
                    self.ready.push_back((slot, entry.slot_epoch));
                }
            }
        }
        // A deadline reached is taken from the heap in earliest-first order and
        // promoted once into `self.due` (even if socket readiness already
        // queued the slot in `self.ready`), while `DUE_SHARE` reserves service
        // for ordinary ready work.
        while let Some(&Reverse((at, slot))) = self.deadlines.peek()
            && at <= now
        {
            self.deadlines.pop();
            if !self.current(slot, at) {
                continue;
            }
            let promote = self.slots[slot]
                .as_ref()
                .is_some_and(|entry| entry.due_ticket == 0);
            let ticket = if promote { self.issue_ticket() } else { 0 };
            if let Some(Some(entry)) = self.slots.get_mut(slot) {
                #[cfg(test)]
                entry.link.mark_busy();
                entry.run_needed = true;
                if promote {
                    entry.due_ticket = ticket;
                    self.due.push_back((slot, ticket));
                }
            }
        }
        Some(now)
    }
}

fn run(poll: Poll, shared: &Shared) {
    let mut lp = Loop::new(poll);
    #[cfg(test)]
    {
        lp.pre_core_flush = Some(Arc::clone(&shared.pre_core_flush));
    }
    loop {
        if !lp.take(shared) {
            return;
        }
        lp.run_ready(None);
        let deadline = lp.deadline();
        if !lp.wait(shared, deadline, &|| false) {
            return;
        }
    }
}

// ---------------------------------------------------------------------------
// Single-owner mode (`--io-threads 0`, opt-in prototype): no reactor thread.
// The pool has one `Shared` and no thread; the coordinator thread owns its
// `Loop` (`install_inline`) and steps it between its own passes
// (`inline_drive`), and its idle wait is the loop's `epoll_wait`
// (`inline_wait`). A task notified by the coordinator itself between the
// steps of its loop is marked runnable in the loop directly
// (`Link::notify_owned`); one notified while the loop steps is queued under
// an uncontended lock, and costs no wake-up either: `sleeping` is false
// while the coordinator runs.

static INLINE: AtomicBool = AtomicBool::new(false);
static INLINE_POLL: Mutex<Option<Poll>> = Mutex::new(None);

/// Selects the single-owner mode before the pool initializes.
pub fn configure_inline() {
    INLINE.store(true, Ordering::SeqCst);
}

/// Whether the single-owner mode was selected.
#[must_use]
pub fn inline_configured() -> bool {
    INLINE.load(Ordering::SeqCst)
}

struct Owned {
    lp: Loop,
    shared: Arc<Shared>,
    wake: Wake,
}

thread_local! {
    static OWNED: std::cell::RefCell<Option<Owned>> = const { std::cell::RefCell::new(None) };
    static MOVED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Counts the socket bytes this thread moved (the inline pass budget).
#[inline]
pub(crate) fn note_bytes(count: usize) {
    if INLINE.load(Ordering::Relaxed) {
        MOVED.with(|moved| moved.set(moved.get().wrapping_add(count as u64)));
    }
}

pub(crate) fn moved_bytes() -> u64 {
    MOVED.with(std::cell::Cell::get)
}

thread_local! {
    static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// This test thread counts as the owner does (`note_read`).
    static COUNT_READS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes the calling test thread count as the single-owner thread does.
#[cfg(test)]
pub(super) fn count_reads_for_test() {
    COUNT_READS.with(|count| count.set(true));
}

/// Counts the inputs this thread published to the core, a terminal fact
/// included (single-owner mode: a transport step that published none only
/// wrote). Counted where an input is published, not where bytes are read:
/// a held packet or a leftover is published without a `recv`, and a read
/// of part of a packet publishes nothing (SO4).
#[inline]
pub(crate) fn note_read(count: usize) {
    #[cfg(test)]
    let counting = INLINE.load(Ordering::Relaxed) || COUNT_READS.with(std::cell::Cell::get);
    #[cfg(not(test))]
    let counting = INLINE.load(Ordering::Relaxed);
    if counting {
        READ.with(|read| read.set(read.get().wrapping_add(count as u64)));
    }
}

/// The inputs this thread published so far.
pub(crate) fn read_bytes() -> u64 {
    READ.with(std::cell::Cell::get)
}

/// Makes the calling thread the owner of the single-owner loop and ties
/// `wake` to it: a signal raised while the owner sleeps in `epoll_wait`
/// interrupts it through the loop's waker (`Shared::alert`).
pub(crate) fn install_inline(wake: &Wake) -> io::Result<()> {
    let pool = Reactors::shared()?;
    let shared = pool.threads[0].0.clone();
    let poll = INLINE_POLL
        .lock()
        .map_err(|_| io::Error::other("single-owner poll lock"))?
        .take()
        .ok_or_else(|| io::Error::other("the single-owner loop is not available"))?;
    let alert = shared.clone();
    wake.set_alert(Arc::new(move || alert.alert()));
    crate::wake::mark_owner();
    OWNED.with(|owned| {
        *owned.borrow_mut() = Some(Owned {
            lp: Loop::new(poll),
            shared,
            wake: wake.clone(),
        });
    });
    Ok(())
}

/// Whether this thread owns the single-owner loop.
pub(crate) fn inline_installed() -> bool {
    OWNED.with(|owned| owned.borrow().is_some())
}

/// The start of one single-owner pass: its clock reading and the bytes
/// moved so far. Every transport step of the pass shares its budget.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PassStart {
    at: Instant,
    bytes: u64,
}

/// A pass starts at `now`, the clock read after its `epoll_wait`.
pub(crate) fn inline_pass_start(now: Instant) -> PassStart {
    PassStart {
        at: now,
        bytes: moved_bytes(),
    }
}

/// What one transport step of a pass did.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Drive {
    /// A task ran.
    pub ran: bool,
    /// The pass budget is spent: the pass ends and the next one follows
    /// without blocking.
    pub spent: bool,
}

/// One transport step of the owner's pass: the queued messages (frames
/// the coordinator published, registrations), then the ready tasks within
/// the pass budget. No poll: the pass polled once, before it started.
pub(crate) fn inline_drive(start: &PassStart) -> Drive {
    OWNED.with(|owned| {
        let mut guard = owned.borrow_mut();
        let Some(owned) = guard.as_mut() else {
            return Drive::default();
        };
        if !owned.lp.take(&owned.shared) || !owned.lp.has_runnable() {
            return Drive::default();
        }
        let (ran, spent) = owned
            .lp
            .run_ready(Some((INLINE_BUDGET, start.at, start.bytes)));
        Drive { ran, spent }
    })
}

/// Whether the owner's loop has a task ready or a message queued: the
/// next wait does not block (`Loop::timeout`, `Shared::sleep`).
pub(crate) fn inline_has_work() -> bool {
    OWNED.with(|owned| {
        owned.borrow().as_ref().is_some_and(|owned| {
            owned.lp.has_runnable_readonly()
                || (owned.shared.queued.load(Ordering::Acquire)
                    && owned
                        .shared
                        .queue
                        .lock()
                        .map_or(true, |queue| !queue.is_empty()))
        })
    })
}

/// The owner's one wait per pass: `epoll_wait` until `until` at most (and
/// until the earliest deadline of its tasks, if one is earlier; `None` for
/// no bound of its own), at once when a task is ready, a
/// message is queued or its `Wake` is signalled. The signal is consumed. Returns the clock
/// read after the poll, the clock of the pass that follows.
///
/// No signal is lost across the final check and the poll: the owner sets
/// `sleeping` (SeqCst) and then reads the `Wake`'s pending flag (SeqCst); a
/// producer sets pending (SeqCst) and then reads `sleeping` (SeqCst) and, if
/// set, writes the waker. In the single total order of these four
/// operations one side sees the other: either the owner does not block, or
/// the producer writes the eventfd, which is readable until the poll
/// returns it.
///
/// An unrecoverable poll error ends the loop as it ends a reactor thread
/// (SO7): its tasks are finished, the owner gives the loop up, a later
/// registration is refused (`Shared::leave`), and the error is returned.
pub(crate) fn inline_wait(until: Option<Instant>) -> io::Result<Instant> {
    OWNED.with(|owned| {
        let mut guard = owned.borrow_mut();
        let Some(state) = guard.as_mut() else {
            return Err(io::Error::other("the single-owner loop is not installed"));
        };
        // An instant: what precedes the poll (the queue's lock in
        // `Shared::sleep`, a descheduling of the owner before the call)
        // takes from the bound, it does not add to it.
        let deadline = match (until, state.lp.deadline()) {
            (Some(bound), Some(own)) => Some(bound.min(own)),
            (bound, own) => bound.or(own),
        };
        let wake = &state.wake;
        let now = state
            .lp
            .wait_with(&state.shared, Some(deadline), &|| wake.is_pending());
        // Consumed: the pass that follows takes what the signal announced.
        // A plain load first (`take_pending`): a signal raised after the
        // poll that the load misses stays pending, and the next blocking
        // wait reads it (SeqCst, after `sleeping`) and polls without
        // blocking. Nothing is lost; at most one more pass.
        let _ = wake.take_pending();
        match now {
            Some(now) => Ok(now),
            None => {
                if let Some(state) = guard.take() {
                    state.shared.leave();
                }
                Err(io::Error::other("single-owner poll failed"))
            }
        }
    })
}

/// The owner's poll after a pass that left work: `epoll_wait` without
/// blocking and without advertising sleep (`Shared::poll_now`), so no
/// producer writes the eventfd for it, then the tasks it reported queued.
/// The `Wake`'s signal is consumed as after a wait: the pass that follows
/// takes what it announced. Returns the clock read after the poll.
pub(crate) fn inline_poll_now() -> io::Result<Instant> {
    OWNED.with(|owned| {
        let mut guard = owned.borrow_mut();
        let Some(state) = guard.as_mut() else {
            return Err(io::Error::other("the single-owner loop is not installed"));
        };
        let now = state.lp.wait_with(&state.shared, None, &|| false);
        // As after a wait (`inline_wait`).
        let _ = state.wake.take_pending();
        match now {
            Some(now) => Ok(now),
            None => {
                if let Some(state) = guard.take() {
                    state.shared.leave();
                }
                Err(io::Error::other("single-owner poll failed"))
            }
        }
    })
}

/// A pause of the coordinator while it waits for its transports (takeover,
/// shutdown): in the single-owner mode it drives them meanwhile.
pub(crate) fn pause(duration: Duration) {
    if inline_installed() {
        let _ = inline_drive(&inline_pass_start(Instant::now()));
        let _ = inline_wait(Instant::now().checked_add(duration));
        let _ = inline_drive(&inline_pass_start(Instant::now()));
    } else {
        thread::sleep(duration);
    }
}

/// The bound of one inline pass (`Budget`).
pub(crate) const INLINE_BUDGET: Budget = Budget {
    time: Duration::from_micros(500),
    bytes: 256 * 1024,
};
// A burst that ends on its time ends the pass budget too (`run_ready`).
const _: () = assert!(INLINE_BUDGET.time.as_nanos() == BURST_TIME.as_nanos());

/// Tests: the timed wake-ups of a pool's threads, and a pool whose only
/// loop the test thread owns, as the single owner does.
#[cfg(test)]
impl Reactors {
    /// The blocking waits of the pool's threads so far that their bound
    /// ended, not an event or a wake-up.
    pub(crate) fn timed_wakes_for_test(&self) -> usize {
        self.threads
            .iter()
            .map(|(shared, _)| shared.timed_out.load(Ordering::SeqCst))
            .sum()
    }

    /// Waits up to 5 s for reactor thread `index` to enter a blocking wait
    /// and returns that wait's bound (`None`: only an event ends it).
    pub(super) fn blocked_bound_for_test(&self, index: usize) -> Option<Duration> {
        let shared = &self.threads[index].0;
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(bound) = *shared.blocked.lock().unwrap() {
                return bound;
            }
            assert!(Instant::now() < deadline, "the reactor never blocked");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Injects an unrecoverable poll failure on reactor thread `index`.
    pub(super) fn fail_for_test(&self, index: usize) {
        self.threads[index].0.send(Message::Fail);
    }

    /// Installs a one-shot barrier that pauses reactor thread `index`
    /// immediately before `CoreWakeHold` drops at the end of a held pass.
    pub(super) fn set_pre_core_flush_hold_for_test(
        &self,
        index: usize,
        reached: std::sync::mpsc::SyncSender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) {
        *self.threads[index].0.pre_core_flush.lock().unwrap() = Some((reached, release));
    }

    /// A pool of one loop, owned by the calling thread as `install_inline`
    /// makes the coordinator its owner: its tasks run in `inline_pass_for_test`.
    /// Dropped, it finishes them, cancelled, and gives the loop up.
    pub(crate) fn inline_for_test() -> InlinePool {
        let shared = install_test_owner();
        InlinePool(Self {
            threads: vec![(shared.clone(), None)],
            next: AtomicUsize::new(0),
            id: shared.pool,
        })
    }
}

/// Tests: a pool whose loop the test thread owns (`Reactors::inline_for_test`).
#[cfg(test)]
pub(crate) struct InlinePool(pub(crate) Reactors);

#[cfg(test)]
impl InlinePool {
    /// One pass of the owner: its wait, at most `bound` and at most until
    /// the earliest deadline of its tasks, then its tasks within the pass
    /// budget.
    pub(crate) fn pass(&self, bound: Duration) {
        let now = inline_wait(Instant::now().checked_add(bound)).expect("the owner's poll");
        let _ = inline_drive(&inline_pass_start(now));
    }
}

#[cfg(test)]
impl InlinePool {
    /// Ties `wake` to this owner's loop and marks the calling thread its
    /// owner, as `install_inline` does for the coordinator's signal.
    pub(crate) fn tie_wake_for_test(&self, wake: &Wake) {
        let shared = self.0.threads[0].0.clone();
        wake.set_alert(Arc::new(move || shared.alert()));
        crate::wake::mark_owner();
    }
}

#[cfg(test)]
impl Drop for InlinePool {
    fn drop(&mut self) {
        if let Some(owned) = OWNED.with(|owned| owned.borrow_mut().take()) {
            let Owned { mut lp, .. } = owned;
            for entry in lp.slots.drain(..).flatten() {
                retire(&lp.poll, entry, "cancelled");
            }
        }
    }
}

#[cfg(test)]
thread_local! {
    /// The next poll of this thread fails as an unrecoverable one does.
    static FAIL_POLL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes the calling test thread the owner of a single-owner loop of its
/// own (a fresh poll, not the pool's), as `install_inline` does.
#[cfg(test)]
fn install_test_owner() -> Arc<Shared> {
    let poll = Poll::new().unwrap();
    let shared = Arc::new(Shared::new_inline(
        Waker::new(poll.registry(), WAKER).unwrap(),
        POOLS.fetch_add(1, Ordering::Relaxed),
    ));
    OWNED.with(|owned| {
        *owned.borrow_mut() = Some(Owned {
            lp: Loop::new(poll),
            shared: shared.clone(),
            wake: Wake::new(),
        });
    });
    shared
}

/// A loop of its own, stepped by a test as the single-owner pass steps the
/// owner's: queued messages, the ready tasks within the inline budget, then
/// one poll that does not block. Its poll is a real `epoll` instance.
#[cfg(test)]
pub(super) struct InlineHarness {
    lp: Loop,
    shared: Arc<Shared>,
    link: Arc<Link>,
}

#[cfg(test)]
impl InlineHarness {
    pub(super) fn new(task: Box<dyn Driven>) -> Self {
        let poll = Poll::new().unwrap();
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        let link = Arc::new(Link {
            shared: shared.clone(),
            wake: Wake::new(),
            slot_gen: AtomicU64::new(UNREGISTERED_GEN),
            dirty: SyncAtomicU64::new(0),
            owed: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            #[cfg(test)]
            runs: AtomicU64::new(0),
            gate: None,
            ended: AtomicBool::new(false),
        });
        shared.send(Message::Register(link.clone(), task));
        Self {
            lp: Loop::new(poll),
            shared,
            link,
        }
    }

    /// One pass. Returns whether a task ran.
    pub(super) fn pass(&mut self) -> bool {
        assert!(self.lp.take(&self.shared));
        let (ran, _) = self
            .lp
            .run_ready(Some((INLINE_BUDGET, Instant::now(), moved_bytes())));
        assert!(self.lp.wait_with(&self.shared, None, &|| false).is_some());
        ran
    }

    /// The task was retired.
    pub(super) fn finished(&self) -> bool {
        self.link.is_finished()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::os::fd::AsRawFd;
    use std::sync::mpsc;

    /// Echoes what it reads, counts its turns, ends on end of file.
    struct Echo {
        stream: TcpStream,
        turns: Arc<AtomicUsize>,
        ended: mpsc::Sender<&'static str>,
        /// While set, the task does nothing and reports this deadline.
        hold: Arc<Mutex<Option<Instant>>>,
    }

    impl Driven for Echo {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(
            &mut self,
            _scratch: &mut super::super::ReactorScratch,
        ) -> Result<Turn, &'static str> {
            self.turns.fetch_add(1, Ordering::SeqCst);
            if let Some(deadline) = *self.hold.lock().unwrap() {
                return Ok(Turn {
                    progress: false,
                    deadline: Some(deadline),
                    settled: false,
                });
            }
            let mut bytes = [0u8; 64];
            match self.stream.read(&mut bytes) {
                Ok(0) => Err("eof"),
                Ok(count) => {
                    self.stream
                        .write_all(&bytes[..count])
                        .map_err(|_| "write")?;
                    Ok(Turn {
                        progress: true,
                        deadline: None,
                        settled: false,
                    })
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(Turn::default()),
                Err(_) => Err("read"),
            }
        }
        fn finish(self: Box<Self>, code: &'static str) {
            let _ = self.ended.send(code);
        }
    }

    struct Fixture {
        peer: TcpStream,
        link: Arc<Link>,
        turns: Arc<AtomicUsize>,
        ended: mpsc::Receiver<&'static str>,
        hold: Arc<Mutex<Option<Instant>>>,
    }

    fn echo(pool: &Reactors) -> Fixture {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let turns = Arc::new(AtomicUsize::new(0));
        let hold = Arc::new(Mutex::new(None));
        let (sender, ended) = mpsc::channel();
        let link = pool.link(Wake::new());
        pool.register(
            &link,
            Box::new(Echo {
                stream,
                turns: turns.clone(),
                ended: sender,
                hold: hold.clone(),
            }),
        );
        Fixture {
            peer,
            link,
            turns,
            ended,
            hold,
        }
    }

    #[test]
    fn a_task_runs_on_readiness_and_rests_between_events() {
        let pool = Reactors::new(1).unwrap();
        let mut fixture = echo(&pool);
        fixture.peer.write_all(b"ping").unwrap();
        let mut reply = [0u8; 4];
        fixture.peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"ping");
        thread::sleep(Duration::from_millis(50));
        let rested = fixture.turns.load(Ordering::SeqCst);
        thread::sleep(Duration::from_millis(200));
        assert_eq!(
            fixture.turns.load(Ordering::SeqCst),
            rested,
            "an idle task was run without an event"
        );
        assert!(!fixture.link.is_finished());
    }

    #[test]
    fn a_notification_runs_the_task_once_and_a_task_runs_again_at_its_deadline() {
        let pool = Reactors::new(1).unwrap();
        let fixture = echo(&pool);
        thread::sleep(Duration::from_millis(50));
        let before = fixture.turns.load(Ordering::SeqCst);
        fixture.link.notify();
        fixture.link.notify();
        thread::sleep(Duration::from_millis(100));
        let after = fixture.turns.load(Ordering::SeqCst);
        assert!(after > before, "a notification did not run the task");
        assert!(
            after <= before + 2,
            "idempotent notifications ran it {after} times"
        );
        // A task that reports a deadline is run again at it, without any
        // event, and not before. Run there, it reports the same deadline,
        // now past: a deadline is armed when it changes, so the task is
        // not run again in a loop.
        let deadline = Instant::now() + Duration::from_millis(300);
        *fixture.hold.lock().unwrap() = Some(deadline);
        fixture.link.notify();
        within_patience("the notified run did not take place", || {
            fixture.turns.load(Ordering::SeqCst) > after
        });
        let held = fixture.turns.load(Ordering::SeqCst);
        thread::sleep(deadline.saturating_duration_since(Instant::now()) / 2);
        assert_eq!(
            fixture.turns.load(Ordering::SeqCst),
            held,
            "a task was run before its deadline"
        );
        within_patience("the task was not run at its deadline", || {
            fixture.turns.load(Ordering::SeqCst) > held
        });
        assert!(Instant::now() >= deadline, "the task was run early");
        thread::sleep(Duration::from_millis(100));
        assert_eq!(
            fixture.turns.load(Ordering::SeqCst),
            held + 1,
            "a deadline that did not change ran the task again"
        );
        // A value the core consumed from a full lane runs the task as well.
        *fixture.hold.lock().unwrap() = None;
        fixture.link.notify();
        thread::sleep(Duration::from_millis(50));
        let settled = fixture.turns.load(Ordering::SeqCst);
        fixture.link.consumed();
        thread::sleep(Duration::from_millis(50));
        assert_eq!(fixture.turns.load(Ordering::SeqCst), settled);
        fixture.link.owe();
        fixture.link.consumed();
        thread::sleep(Duration::from_millis(50));
        assert!(fixture.turns.load(Ordering::SeqCst) > settled);
    }

    /// A reactor that left its loop on an unrecoverable error finishes the
    /// tasks it had and refuses the ones registered afterwards: none is
    /// left without a driver.
    #[test]
    fn a_dead_reactor_finishes_what_is_registered_with_it() {
        let pool = Reactors::new(1).unwrap();
        let before = echo(&pool);
        pool.threads[0].0.send(Message::Fail);
        assert_eq!(
            before.ended.recv_timeout(Duration::from_secs(5)).unwrap(),
            "reactor_poll"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !pool.threads[0].0.dead.load(Ordering::SeqCst) {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        let after = echo(&pool);
        assert_eq!(
            after.ended.recv_timeout(Duration::from_secs(5)).unwrap(),
            "reactor_unavailable"
        );
        assert!(after.link.is_finished());
    }

    #[test]
    fn a_held_wake_up_is_given_when_the_hold_ends() {
        let pool = Reactors::new(1).unwrap();
        let fixture = echo(&pool);
        thread::sleep(Duration::from_millis(50));
        let before = fixture.turns.load(Ordering::SeqCst);
        let held = pool.hold();
        fixture.link.notify();
        drop(held);
        let deadline = Instant::now() + Duration::from_millis(500);
        while fixture.turns.load(Ordering::SeqCst) == before {
            assert!(
                Instant::now() < deadline,
                "the wake-up owed at the end of the hold was not given"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_terminal_turn_publishes_its_facts_before_the_link_reads_finished() {
        let pool = Reactors::new(1).unwrap();
        let fixture = echo(&pool);
        drop(fixture.peer);
        assert_eq!(
            fixture.ended.recv_timeout(Duration::from_secs(5)).unwrap(),
            "eof"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !fixture.link.is_finished() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
        // A notification for a retired task is ignored.
        fixture.link.notify();
    }

    /// Ends at its first turn. Its `finish` tells the test it began and
    /// returns when the test lets it: the terminal facts are being published.
    struct SlowEnd {
        stream: TcpStream,
        began: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    impl Driven for SlowEnd {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(
            &mut self,
            _scratch: &mut super::super::ReactorScratch,
        ) -> Result<Turn, &'static str> {
            Err("eof")
        }
        fn finish(self: Box<Self>, _code: &'static str) {
            let _ = self.began.send(());
            let _ = self.release.recv();
        }
    }

    #[test]
    fn a_link_does_not_read_finished_while_its_task_publishes_its_terminal_facts() {
        let pool = Reactors::new(1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let (began, in_finish) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let link = pool.link(Wake::new());
        pool.register(
            &link,
            Box::new(SlowEnd {
                stream,
                began,
                release: released,
            }),
        );
        in_finish.recv_timeout(Duration::from_secs(5)).unwrap();
        // `finish` has not returned: a core that read the flag now would
        // take the lanes as complete before the terminal facts are in them.
        assert!(
            !link.is_finished(),
            "finished was set before the terminal facts were published"
        );
        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !link.is_finished() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn dropping_the_pool_finishes_every_task_as_cancelled() {
        let pool = Reactors::new(2).unwrap();
        let first = echo(&pool);
        let second = echo(&pool);
        drop(pool);
        assert_eq!(first.ended.try_recv().unwrap(), "cancelled");
        assert_eq!(second.ended.try_recv().unwrap(), "cancelled");
        assert!(first.link.is_finished() && second.link.is_finished());
    }

    #[test]
    fn stale_run_slot_cannot_target_replacement_across_generation_rollover() {
        let poll = Poll::new().unwrap();
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        let mut slots: Vec<Option<Entry>> = Vec::new();
        let mut free: Vec<usize> = Vec::new();
        let mut ready: VecDeque<(usize, u64)> = VecDeque::new();
        let mut next_gen: u32 = 1;
        let mut next_epoch: u64 = 1;

        let make_task = || {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            let (sender, _ended) = mpsc::channel();
            let link = Arc::new(Link {
                shared: shared.clone(),
                wake: Wake::new(),
                slot_gen: AtomicU64::new(UNREGISTERED_GEN),
                dirty: SyncAtomicU64::new(0),
                owed: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                #[cfg(test)]
                runs: AtomicU64::new(0),
                gate: None,
                ended: AtomicBool::new(false),
            });
            let task: Box<dyn Driven> = Box::new(Echo {
                stream,
                turns: Arc::new(AtomicUsize::new(0)),
                ended: sender,
                hold: Arc::new(Mutex::new(None)),
            });
            (peer, link, task)
        };

        // 1. Register first connection in slot 0 at generation 1 and retain its wake token.
        let (_p1, link1, task1) = make_task();
        assert!(apply_message(
            Message::Register(link1.clone(), task1),
            &poll,
            &mut slots,
            &mut free,
            &mut ready,
            &mut next_gen,
            &mut next_epoch,
        ));
        let stale_wake = link1.slot_gen.load(Ordering::SeqCst);
        assert_ne!(stale_wake, UNREGISTERED_GEN);

        // Retire slot 0 and seed next_gen at u32::MAX (rollover boundary).
        retire(&poll, slots[0].take().unwrap(), "eof");
        free.push(0);
        ready.clear();
        next_gen = u32::MAX;

        // 2. Register and retire one connection at the rollover boundary, then register
        //    the replacement in the reused slot 0.
        let (_p2, link2, task2) = make_task();
        assert!(apply_message(
            Message::Register(link2, task2),
            &poll,
            &mut slots,
            &mut free,
            &mut ready,
            &mut next_gen,
            &mut next_epoch,
        ));
        retire(&poll, slots[0].take().unwrap(), "eof");
        free.push(0);
        ready.clear();

        let (_p3, link3, task3) = make_task();
        assert!(apply_message(
            Message::Register(link3.clone(), task3),
            &poll,
            &mut slots,
            &mut free,
            &mut ready,
            &mut next_gen,
            &mut next_epoch,
        ));
        ready.clear();
        {
            let entry = slots[0].as_mut().unwrap();
            entry.in_ready = false;
            entry.run_needed = false;
        }
        link3.dirty.store(ASKED, Ordering::SeqCst);

        // 3. Delivering the stale RunSlot from connection 1 must NOT touch the
        //    replacement's dirty flag, queued flags, or ready queue.
        assert!(apply_message(
            Message::RunSlot(stale_wake),
            &poll,
            &mut slots,
            &mut free,
            &mut ready,
            &mut next_gen,
            &mut next_epoch,
        ));
        assert!(
            link3.dirty.load(Ordering::SeqCst) != 0,
            "stale wake must not clear replacement dirty flag"
        );
        assert!(
            !slots[0].as_ref().unwrap().in_ready,
            "stale wake must not mark replacement queued"
        );
        assert!(
            !slots[0].as_ref().unwrap().run_needed,
            "stale wake must not mark replacement runnable"
        );
        assert!(
            ready.is_empty(),
            "stale wake must not schedule replacement task"
        );

        // 4. The replacement itself must still be wakeable via Link::notify().
        link3.dirty.store(0, Ordering::SeqCst);
        link3.notify();
        let mut msgs = Vec::new();
        assert!(shared.take(&mut msgs));
        assert_eq!(msgs.len(), 1);
        for msg in msgs {
            assert!(apply_message(
                msg,
                &poll,
                &mut slots,
                &mut free,
                &mut ready,
                &mut next_gen,
                &mut next_epoch,
            ));
        }
        assert!(slots[0].as_ref().unwrap().in_ready);
        assert!(slots[0].as_ref().unwrap().run_needed);
        assert_eq!(ready.pop_front().map(|(slot, _)| slot), Some(0));

        // Clean up slot 0.
        retire(&poll, slots[0].take().unwrap(), "cancelled");
    }

    /// A task whose every turn advances and costs a long time (a turn that
    /// moves 64 KiB publications costs milliseconds) runs one turn of a
    /// burst only: the other task of its thread is served between any two of
    /// its turns, not after 64 of them.
    struct Spinner {
        stream: TcpStream,
        id: u8,
        order: Arc<Mutex<Vec<u8>>>,
        stop: Arc<AtomicBool>,
    }

    impl Driven for Spinner {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(
            &mut self,
            _scratch: &mut super::super::ReactorScratch,
        ) -> Result<Turn, &'static str> {
            if self.stop.load(Ordering::SeqCst) {
                return Err("stopped");
            }
            self.order.lock().unwrap().push(self.id);
            // Longer than the time budget of a burst, whatever the machine.
            thread::sleep(BURST_TIME + Duration::from_millis(1));
            Ok(Turn {
                progress: true,
                deadline: None,
                settled: false,
            })
        }
        fn finish(self: Box<Self>, _code: &'static str) {}
    }

    #[test]
    fn a_task_with_slow_turns_yields_its_thread_after_each_turn() {
        let pool = Reactors::new(1).unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut peers = Vec::new();
        for id in [1u8, 2] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            peers.push(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            let link = pool.link(Wake::new());
            pool.register(
                &link,
                Box::new(Spinner {
                    stream,
                    id,
                    order: order.clone(),
                    stop: stop.clone(),
                }),
            );
            link.notify();
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        // More than two bursts of 64 turns.
        while order.lock().unwrap().len() < 3 * TURNS && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        stop.store(true, Ordering::SeqCst);
        let order = order.lock().unwrap().clone();
        assert!(
            order.len() >= 3 * TURNS,
            "the tasks ran {} turns",
            order.len()
        );
        // From the first turn of the second task on, neither runs twice in
        // a row: each burst ends after one slow turn.
        let both = order.iter().position(|&id| id != order[0]).unwrap();
        let longest = order[both..]
            .chunk_by(|a, b| a == b)
            .map(<[u8]>::len)
            .max()
            .unwrap();
        assert!(
            longest <= 1,
            "one task took {longest} consecutive slow turns: {order:?}"
        );
    }

    /// Review SO6: once a single-owner pass has spent its budget, no
    /// transport turn runs before the next poll. A drive whose slow turns
    /// spent it says so, and a later drive of the same pass (after a
    /// coordinator step) runs nothing.
    #[test]
    fn a_spent_single_owner_pass_runs_no_further_transport_turn() {
        let shared = install_test_owner();
        let order = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut peers = Vec::new();
        for id in [1u8, 2] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            peers.push(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            let link = Arc::new(Link {
                shared: shared.clone(),
                wake: Wake::new(),
                slot_gen: AtomicU64::new(UNREGISTERED_GEN),
                dirty: SyncAtomicU64::new(0),
                owed: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                #[cfg(test)]
                runs: AtomicU64::new(0),
                gate: None,
                ended: AtomicBool::new(false),
            });
            shared.send(Message::Register(
                link,
                Box::new(Spinner {
                    stream,
                    id,
                    order: order.clone(),
                    stop: stop.clone(),
                }),
            ));
        }
        let start = inline_pass_start(Instant::now());
        let first = inline_drive(&start);
        let turns = order.lock().unwrap().len();
        assert!(first.ran && turns >= 1);
        assert!(
            first.spent,
            "the drive that spent the pass budget did not say so"
        );
        // The coordinator's step, then the drive that flushes its writes.
        let second = inline_drive(&start);
        assert_eq!(
            order.lock().unwrap().len(),
            turns,
            "a transport turn ran after the pass budget was spent"
        );
        assert!(second.spent);
        stop.store(true, Ordering::SeqCst);
        OWNED.with(|owned| owned.borrow_mut().take());
    }

    /// Audit B9: a pool whose second worker cannot start leaves no worker
    /// running: the first is stopped and joined before the error returns.
    #[test]
    fn a_pool_that_cannot_start_a_worker_stops_those_it_started() {
        let mut started = Vec::new();
        assert!(Reactors::start(2, Some(1), &mut started).is_err());
        assert_eq!(started.len(), 1, "the first worker was started");
        assert!(
            started[0].dead.load(Ordering::SeqCst),
            "the first worker still runs after the pool failed to start"
        );
    }

    /// Review SO7: an unrecoverable poll error ends the single-owner loop as
    /// it ends a reactor thread. Its tasks are finished, the owner's wait
    /// reports the failure, and a later registration (into a slot the loop
    /// had recycled) is refused, not served by a loop that no longer polls.
    #[test]
    fn a_fatal_poll_error_ends_the_single_owner_loop_and_refuses_later_registrations() {
        let shared = install_test_owner();
        let task = |shared: &Arc<Shared>| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            let (sender, ended) = mpsc::channel();
            let link = Arc::new(Link {
                shared: shared.clone(),
                wake: Wake::new(),
                slot_gen: AtomicU64::new(UNREGISTERED_GEN),
                dirty: SyncAtomicU64::new(0),
                owed: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                #[cfg(test)]
                runs: AtomicU64::new(0),
                gate: None,
                ended: AtomicBool::new(false),
            });
            shared.send(Message::Register(
                link.clone(),
                Box::new(Echo {
                    stream,
                    turns: Arc::new(AtomicUsize::new(0)),
                    ended: sender,
                    hold: Arc::new(Mutex::new(None)),
                }),
            ));
            (peer, link, ended)
        };
        let pass = || {
            let _ = inline_wait(Some(Instant::now()));
            let _ = inline_drive(&inline_pass_start(Instant::now()));
        };
        let (first, _, first_ended) = task(&shared);
        let (_second, _, second_ended) = task(&shared);
        pass();
        // The first task ends: its slot is recycled.
        drop(first);
        let deadline = Instant::now() + Duration::from_secs(5);
        while first_ended.try_recv().is_err() {
            assert!(Instant::now() < deadline, "the first task did not end");
            pass();
            thread::sleep(Duration::from_millis(1));
        }
        FAIL_POLL.with(|fail| fail.set(true));
        let _ = inline_wait(Some(Instant::now()));
        assert_eq!(second_ended.try_recv(), Ok("reactor_poll"));
        let (_third, third_link, third_ended) = task(&shared);
        let _ = inline_drive(&inline_pass_start(Instant::now()));
        assert_eq!(
            third_ended.try_recv(),
            Ok("reactor_unavailable"),
            "a registration after the fatal poll error was not refused"
        );
        assert!(third_link.is_finished());
        assert!(
            !inline_installed(),
            "the owner still holds a loop that no longer polls"
        );
    }

    /// Tests a reactor thread that blocks: waits up to 5 s for it to enter a
    /// blocking wait and returns that wait's bound (`None`: only an event
    /// ends it).
    fn blocked_bound(shared: &Shared) -> Option<Duration> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(bound) = *shared.blocked.lock().unwrap() {
                return bound;
            }
            assert!(Instant::now() < deadline, "the reactor never blocked");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Waits up to 5 s for `done`.
    fn within_patience(what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// A reactor with nothing ready and no task holding a deadline waits
    /// for an event only: no rest wake-up.
    #[test]
    fn a_silent_reactor_waits_for_an_event_only() {
        let pool = Reactors::new(1).unwrap();
        let shared = pool.threads[0].0.clone();
        assert_eq!(
            blocked_bound(&shared),
            None,
            "an empty reactor wakes on a timer"
        );
        let fixture = echo(&pool);
        within_patience("the new task never ran", || {
            fixture.turns.load(Ordering::SeqCst) > 0
        });
        thread::sleep(Duration::from_millis(20));
        assert_eq!(
            blocked_bound(&shared),
            None,
            "a reactor whose task rests wakes on a timer"
        );
    }

    /// Writes what the test queued for it, as a connection's output queue
    /// is written; ends `cancelled` once the test cancels it, as
    /// `Connection::close` cancels a task.
    struct Probe {
        stream: TcpStream,
        out: Arc<Mutex<Vec<u8>>>,
        cancelled: Arc<AtomicBool>,
        turns: Arc<AtomicUsize>,
        ended: mpsc::Sender<&'static str>,
    }

    impl Driven for Probe {
        fn descriptor(&self) -> RawFd {
            self.stream.as_raw_fd()
        }
        fn turn(
            &mut self,
            _scratch: &mut super::super::ReactorScratch,
        ) -> Result<Turn, &'static str> {
            self.turns.fetch_add(1, Ordering::SeqCst);
            if self.cancelled.load(Ordering::SeqCst) {
                return Err("cancelled");
            }
            let out = std::mem::take(&mut *self.out.lock().unwrap());
            if out.is_empty() {
                return Ok(Turn::default());
            }
            self.stream.write_all(&out).map_err(|_| "write")?;
            Ok(Turn {
                progress: true,
                deadline: None,
                settled: false,
            })
        }
        fn finish(self: Box<Self>, code: &'static str) {
            let _ = self.ended.send(code);
        }
    }

    struct ProbeFixture {
        peer: TcpStream,
        link: Arc<Link>,
        out: Arc<Mutex<Vec<u8>>>,
        cancelled: Arc<AtomicBool>,
        turns: Arc<AtomicUsize>,
        ended: mpsc::Receiver<&'static str>,
    }

    /// A probe registered with `pool`, once its first turn ran and its
    /// reactor blocks again.
    fn probe(pool: &Reactors) -> ProbeFixture {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let (sender, ended) = mpsc::channel();
        let fixture = ProbeFixture {
            peer,
            link: pool.link(Wake::new()),
            out: Arc::default(),
            cancelled: Arc::default(),
            turns: Arc::default(),
            ended,
        };
        pool.register(
            &fixture.link,
            Box::new(Probe {
                stream,
                out: fixture.out.clone(),
                cancelled: fixture.cancelled.clone(),
                turns: fixture.turns.clone(),
                ended: sender,
            }),
        );
        within_patience("the new task never ran", || {
            fixture.turns.load(Ordering::SeqCst) > 0
        });
        fixture
    }

    /// The reactor of `pool` blocks with its tasks at rest: `blocked`
    /// is cleared and set again by a wait that began after them.
    fn silent(pool: &Reactors) {
        let shared = &pool.threads[0].0;
        thread::sleep(Duration::from_millis(20));
        let _ = blocked_bound(shared);
    }

    /// A new connection wakes a reactor that sleeps for an event only.
    #[test]
    fn a_registration_wakes_a_silent_reactor() {
        let pool = Reactors::new(1).unwrap();
        silent(&pool);
        let fixture = probe(&pool);
        assert!(!fixture.link.is_finished());
    }

    /// A run the core asks for (a frame published, a credit returned, a
    /// value taken from a lane the task found full) wakes a silent reactor.
    #[test]
    fn a_core_signal_wakes_a_silent_reactor() {
        let pool = Reactors::new(1).unwrap();
        let fixture = probe(&pool);
        silent(&pool);
        let before = fixture.turns.load(Ordering::SeqCst);
        fixture.link.notify();
        within_patience("a notification left the task unrun", || {
            fixture.turns.load(Ordering::SeqCst) > before
        });
        silent(&pool);
        let before = fixture.turns.load(Ordering::SeqCst);
        fixture.link.owe();
        fixture.link.consumed();
        within_patience("a consumed value left the owing task unrun", || {
            fixture.turns.load(Ordering::SeqCst) > before
        });
    }

    /// A hold defers the wake-ups of its own producer only: a run asked by
    /// a thread that holds nothing wakes a silent reactor while another
    /// thread keeps its hold (a delivery shard in the middle of its pass),
    /// rather than waiting for that hold to end.
    #[test]
    fn a_hold_of_another_thread_does_not_defer_a_signal() {
        let pool = Arc::new(Reactors::new(1).unwrap());
        let mut fixture = probe(&pool);
        silent(&pool);
        let (holding, held) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let holder = {
            let pool = Arc::clone(&pool);
            thread::spawn(move || {
                let _hold = pool.hold();
                holding.send(()).unwrap();
                let _ = released.recv();
            })
        };
        held.recv().unwrap();
        fixture.out.lock().unwrap().extend_from_slice(b"out");
        fixture.link.notify();
        let mut read = [0u8; 3];
        let read_result = fixture.peer.read_exact(&mut read);
        release.send(()).unwrap();
        holder.join().unwrap();
        read_result.expect("the run was deferred to the hold of another thread");
        assert_eq!(&read, b"out");
    }

    /// A run another thread asked under its hold is not a wake-up a thread
    /// that holds nothing can count on: its notification, which finds the
    /// run already asked, still wakes the silent reactor.
    #[test]
    fn a_run_asked_under_another_threads_hold_does_not_absorb_a_signal() {
        let pool = Arc::new(Reactors::new(1).unwrap());
        let mut fixture = probe(&pool);
        silent(&pool);
        let (holding, held) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let holder = {
            let pool = Arc::clone(&pool);
            let link = Arc::clone(&fixture.link);
            thread::spawn(move || {
                let _hold = pool.hold();
                link.notify();
                holding.send(()).unwrap();
                let _ = released.recv();
            })
        };
        held.recv().unwrap();
        fixture.out.lock().unwrap().extend_from_slice(b"out");
        fixture.link.notify();
        let mut read = [0u8; 3];
        let read_result = fixture.peer.read_exact(&mut read);
        release.send(()).unwrap();
        holder.join().unwrap();
        read_result.expect("the signal was absorbed by a run deferred to another hold");
        assert_eq!(&read, b"out");
    }

    /// An output enqueue, which notifies the task after it queued its
    /// bytes, wakes a silent reactor: the bytes reach the peer.
    #[test]
    fn an_output_enqueue_wakes_a_silent_reactor() {
        let pool = Reactors::new(1).unwrap();
        let mut fixture = probe(&pool);
        silent(&pool);
        fixture.out.lock().unwrap().extend_from_slice(b"out");
        fixture.link.notify();
        let mut read = [0u8; 3];
        fixture.peer.read_exact(&mut read).unwrap();
        assert_eq!(&read, b"out");
    }

    /// A cancellation wakes a silent reactor: a cancelled task, notified as
    /// `Connection::close` notifies it, ends; a dropped pool, which stops
    /// its threads, finishes the task of a sleeping one.
    #[test]
    fn a_cancellation_wakes_a_silent_reactor() {
        let pool = Reactors::new(1).unwrap();
        let fixture = probe(&pool);
        silent(&pool);
        fixture.cancelled.store(true, Ordering::SeqCst);
        fixture.link.notify();
        assert_eq!(
            fixture.ended.recv_timeout(Duration::from_secs(5)),
            Ok("cancelled")
        );
        within_patience("the cancelled task's link never finished", || {
            fixture.link.is_finished()
        });
        let other = probe(&pool);
        silent(&pool);
        let started = Instant::now();
        drop(pool);
        assert_eq!(other.ended.try_recv(), Ok("cancelled"));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// Single-owner mode: the owner's wait is bounded by an instant, not by
    /// the time it had left when it computed the wait. A message announced
    /// (`queued`) makes the owner take the reactor's queue, which another
    /// thread holds meanwhile; its final recheck (`also`) is held until the
    /// instant has passed and finds nothing: the poll gets what is left
    /// after both, nothing, and does not block. A timeout computed before
    /// the recheck would block for the bound.
    #[test]
    fn the_single_owner_wait_ends_at_its_instant_across_the_queue_lock() {
        let mut poll = Poll::new().unwrap();
        let mut events = Events::with_capacity(8);
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        const HELD: Duration = Duration::from_millis(10);
        const BOUND: Duration = Duration::from_millis(30);
        // Announced and empty: the owner must take the lock to see it empty.
        shared.queued.store(true, Ordering::SeqCst);
        let (locked, is_locked) = mpsc::channel();
        let holder = {
            let shared = shared.clone();
            thread::spawn(move || {
                let queue = shared.queue.lock().unwrap();
                locked.send(()).unwrap();
                thread::sleep(HELD);
                drop(queue);
            })
        };
        is_locked.recv().unwrap();
        let deadline = Instant::now() + BOUND;
        let rechecked = AtomicBool::new(false);
        let recheck = || {
            // The barrier: the recheck ends once the instant has passed.
            while Instant::now() <= deadline {
                thread::sleep(Duration::from_millis(1));
            }
            rechecked.store(true, Ordering::SeqCst);
            false
        };
        let blocking_before = shared.waits.lock().unwrap().len();
        shared
            .sleep(&mut poll, &mut events, Some(deadline), &recheck)
            .unwrap();
        holder.join().unwrap();
        assert!(rechecked.load(Ordering::SeqCst), "the recheck never ran");
        let blocking = shared.waits.lock().unwrap()[blocking_before..].to_vec();
        assert!(
            blocking.is_empty(),
            "the poll blocked ({:?}): its timeout was computed before the recheck",
            blocking.iter().map(|wait| wait.bound).collect::<Vec<_>>()
        );
    }

    /// Single-owner mode: a stop raised while the owner sleeps in its
    /// `epoll_wait`, as the signal handler raises it (`StopWaiter`), ends
    /// the wait at once, whatever bound the wait had.
    #[test]
    fn a_stop_ends_the_single_owner_wait() {
        let poll = Poll::new().unwrap();
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        let wake = Wake::new();
        let alert = shared.clone();
        wake.set_alert(Arc::new(move || alert.alert()));
        OWNED.with(|owned| {
            *owned.borrow_mut() = Some(Owned {
                lp: Loop::new(poll),
                shared,
                wake: wake.clone(),
            });
        });
        let stop = crate::wake::StopWaiter::default();
        stop.install(&wake);
        let cancel = Arc::new(AtomicBool::new(false));
        let raiser = {
            let (stop, cancel) = (stop.clone(), cancel.clone());
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                stop.stop(&cancel);
            })
        };
        let started = Instant::now();
        let waited =
            inline_wait(started.checked_add(Duration::from_secs(30))).map(|_| started.elapsed());
        raiser.join().unwrap();
        OWNED.with(|owned| owned.borrow_mut().take());
        assert!(cancel.load(Ordering::SeqCst));
        let waited = waited.unwrap();
        assert!(
            waited < Duration::from_millis(500),
            "the owner slept {waited:?} through the stop"
        );
    }

    /// Single-owner mode: a signal of the owner's `Wake` raised at any
    /// instant around the owner's final check and its `epoll_wait` is never
    /// lost. The owner waits with a long timeout; a producer signals once
    /// per round after a random short delay. A lost signal would cost the
    /// whole timeout.
    #[test]
    fn an_owner_never_sleeps_through_a_signal_raised_around_its_final_check() {
        let mut poll = Poll::new().unwrap();
        let mut events = Events::with_capacity(8);
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        let wake = Wake::new();
        let alert = shared.clone();
        wake.set_alert(Arc::new(move || alert.alert()));
        let rounds = 2000;
        let (go, gone) = mpsc::channel::<u64>();
        let producer = {
            let wake = wake.clone();
            thread::spawn(move || {
                for delay in gone {
                    // 0..~60 µs: around the owner's check and poll entry.
                    let until = Instant::now() + Duration::from_nanos(delay);
                    while Instant::now() < until {
                        std::hint::spin_loop();
                    }
                    wake.wake();
                }
            })
        };
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut worst = Duration::ZERO;
        for _ in 0..rounds {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            go.send(seed % 60_000).unwrap();
            let start = Instant::now();
            loop {
                shared
                    .sleep(
                        &mut poll,
                        &mut events,
                        Instant::now().checked_add(Duration::from_secs(2)),
                        &|| wake.is_pending(),
                    )
                    .unwrap();
                if wake.take() {
                    break;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(1),
                    "a signal was lost"
                );
            }
            worst = worst.max(start.elapsed());
        }
        drop(go);
        producer.join().unwrap();
        assert!(
            worst < Duration::from_millis(500),
            "worst wake latency {worst:?}"
        );
    }

    /// Successive due-timer cohorts must not indefinitely overtake ordinary
    /// ready work: even if due timers continually re-arm at `now`, an ordinary
    /// ready task in `ready` must receive reserved service within a bounded
    /// number of timer executions.
    #[test]
    fn successive_due_timer_cohorts_cannot_starve_ordinary_ready_work() {
        struct RearmingDueTask {
            stream: TcpStream,
            runs: Arc<AtomicUsize>,
        }
        impl Driven for RearmingDueTask {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(
                &mut self,
                _scratch: &mut super::super::ReactorScratch,
            ) -> Result<Turn, &'static str> {
                self.runs.fetch_add(1, Ordering::SeqCst);
                Ok(Turn {
                    progress: false,
                    deadline: Some(Instant::now()),
                    settled: false,
                })
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }

        struct OrdinaryTask {
            stream: TcpStream,
            runs: Arc<AtomicUsize>,
        }
        impl Driven for OrdinaryTask {
            fn descriptor(&self) -> RawFd {
                self.stream.as_raw_fd()
            }
            fn turn(
                &mut self,
                _scratch: &mut super::super::ReactorScratch,
            ) -> Result<Turn, &'static str> {
                self.runs.fetch_add(1, Ordering::SeqCst);
                Ok(Turn::default())
            }
            fn finish(self: Box<Self>, _code: &'static str) {}
        }

        let poll = Poll::new().unwrap();
        let shared = Arc::new(Shared::new(
            Waker::new(poll.registry(), WAKER).unwrap(),
            POOLS.fetch_add(1, Ordering::Relaxed),
        ));
        let mut lp = Loop::new(poll);
        let timer_runs = Arc::new(AtomicUsize::new(0));
        let ordinary_runs = Arc::new(AtomicUsize::new(0));
        let mut _peers = Vec::new();
        let make_link = |shared: &Arc<Shared>| {
            Arc::new(Link {
                shared: Arc::clone(shared),
                wake: Wake::new(),
                slot_gen: AtomicU64::new(UNREGISTERED_GEN),
                dirty: SyncAtomicU64::new(0),
                owed: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                runs: AtomicU64::new(0),
                gate: None,
                ended: AtomicBool::new(false),
            })
        };

        // Register 6 timers that immediately arm a due deadline.
        for _ in 0..6 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            _peers.push(peer);
            shared.send(Message::Register(
                make_link(&shared),
                Box::new(RearmingDueTask {
                    stream,
                    runs: Arc::clone(&timer_runs),
                }),
            ));
        }
        assert!(lp.take(&shared));
        // Initial registration runs arm all 6 deadlines.
        let _ = lp.run_ready(None);
        // Register the ordinary task and run it once so it starts idle.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        _peers.push(peer);
        let ord_link = make_link(&shared);
        shared.send(Message::Register(
            Arc::clone(&ord_link),
            Box::new(OrdinaryTask {
                stream,
                runs: Arc::clone(&ordinary_runs),
            }),
        ));
        assert!(lp.take(&shared));
        let _ = lp.run_ready(None);
        // Drain initial registration EPOLLOUT events on all sockets so only
        // due deadlines and ord_link's explicit notify participate below.
        assert!(lp.wait_with(&shared, None, &|| false).is_some());
        let _ = lp.run_ready(None);
        ordinary_runs.store(0, Ordering::SeqCst);
        timer_runs.store(0, Ordering::SeqCst);

        // Queue ordinary task behind a fresh cohort of 6 due timers, and step
        // passes with a tiny budget (1 task per pass via tiny time budget) so
        // every pass re-polls the due cohort before the next selection!
        ord_link.notify();
        assert!(lp.take(&shared));
        let tiny_budget = Budget {
            time: Duration::ZERO,
            bytes: 0,
        };
        for _ in 0..12 {
            assert!(lp.wait_with(&shared, None, &|| false).is_some());
            assert!(lp.take(&shared));
            let _ = lp.run_ready(Some((tiny_budget, Instant::now(), moved_bytes())));
            if ordinary_runs.load(Ordering::SeqCst) > 0 {
                break;
            }
        }
        assert!(
            ordinary_runs.load(Ordering::SeqCst) > 0,
            "ordinary ready task was starved by successive due timer cohorts (timer_runs={})",
            timer_runs.load(Ordering::SeqCst)
        );
        for entry in lp.slots.drain(..).flatten() {
            retire(&lp.poll, entry, "cancelled");
        }
    }

    /// A task that plays a fixed list of turns, then settles, and logs its
    /// name on every turn. Its descriptor is the read end of a pipe whose
    /// write end it keeps: the poll never reports it, so only notifications
    /// and deadlines queue it. A refused one has no descriptor.
    struct Scripted {
        name: &'static str,
        log: Arc<Mutex<Vec<&'static str>>>,
        script: VecDeque<Result<Turn, &'static str>>,
        pipe: Option<(std::io::PipeReader, std::io::PipeWriter)>,
    }

    impl Driven for Scripted {
        fn descriptor(&self) -> RawFd {
            self.pipe
                .as_ref()
                .map_or(-1, |(reader, _)| reader.as_raw_fd())
        }
        fn turn(
            &mut self,
            _scratch: &mut super::super::ReactorScratch,
        ) -> Result<Turn, &'static str> {
            self.log.lock().unwrap().push(self.name);
            self.script.pop_front().unwrap_or(Ok(Turn {
                settled: true,
                ..Turn::default()
            }))
        }
        fn finish(self: Box<Self>, _code: &'static str) {}
    }

    struct ScriptedLoop {
        shared: Arc<Shared>,
        lp: Loop,
        log: Arc<Mutex<Vec<&'static str>>>,
    }

    impl ScriptedLoop {
        fn new() -> Self {
            let poll = Poll::new().unwrap();
            let shared = Arc::new(Shared::new(
                Waker::new(poll.registry(), WAKER).unwrap(),
                POOLS.fetch_add(1, Ordering::Relaxed),
            ));
            Self {
                shared,
                lp: Loop::new(poll),
                log: Arc::new(Mutex::new(Vec::new())),
            }
        }

        /// Sends the registration of a task; `script: None` is refused by
        /// the poll.
        fn add(
            &self,
            name: &'static str,
            script: Option<Vec<Result<Turn, &'static str>>>,
        ) -> Arc<Link> {
            let link = Arc::new(Link {
                shared: Arc::clone(&self.shared),
                wake: Wake::new(),
                slot_gen: AtomicU64::new(UNREGISTERED_GEN),
                dirty: SyncAtomicU64::new(0),
                owed: AtomicBool::new(false),
                finished: AtomicBool::new(false),
                runs: AtomicU64::new(0),
                gate: None,
                ended: AtomicBool::new(false),
            });
            let pipe = script.is_some().then(|| std::io::pipe().unwrap());
            self.shared.send(Message::Register(
                Arc::clone(&link),
                Box::new(Scripted {
                    name,
                    log: Arc::clone(&self.log),
                    script: script.unwrap_or_default().into(),
                    pipe,
                }),
            ));
            link
        }

        /// The names of the turns logged since the last call, consecutive
        /// turns of one task counted once.
        fn runs(&self) -> Vec<&'static str> {
            let mut log = self.log.lock().unwrap();
            let mut runs: Vec<&'static str> = std::mem::take(&mut *log);
            runs.dedup();
            runs
        }
    }

    impl Drop for ScriptedLoop {
        fn drop(&mut self) {
            for entry in self.lp.slots.drain(..).flatten() {
                retire(&self.lp.poll, entry, "cancelled");
            }
        }
    }

    fn timer_at(at: Instant) -> Result<Turn, &'static str> {
        Ok(Turn {
            deadline: Some(at),
            ..Turn::default()
        })
    }

    /// A task that a due deadline and ordinary readiness both queued, and
    /// that the ordinary queue serviced first (clearing its timer), leaves
    /// no due occurrence behind: its continuation after an ordinary yield
    /// runs in ordinary order, after the due tasks queued behind its old
    /// occurrence.
    #[test]
    fn an_ordinary_turn_that_services_a_timer_does_not_keep_its_due_place() {
        let mut fx = ScriptedLoop::new();
        let past = Instant::now();
        let _d0 = fx.add("D0", Some(vec![timer_at(past)]));
        let mut x_script = vec![timer_at(past + Duration::from_nanos(1))];
        // The ordinary run clears the timer and still has work after its
        // bounded burst: it yields with a run owed.
        x_script.extend((0..TURNS).map(|_| {
            Ok(Turn {
                progress: true,
                ..Turn::default()
            })
        }));
        let x = fx.add("X", Some(x_script));
        let _d1 = fx.add("D1", Some(vec![timer_at(past + Duration::from_nanos(2))]));
        assert!(fx.lp.take(&fx.shared));
        let _ = fx.lp.run_ready(None);
        assert_eq!(fx.runs(), ["D0", "X", "D1"]);

        // X first in `ready`, then `[D0, X, D1]` in `due`, the ordinary
        // share owed.
        x.notify();
        assert!(fx.lp.take(&fx.shared));
        assert!(fx.lp.wait_with(&fx.shared, None, &|| false).is_some());
        fx.lp.due_streak = DUE_SHARE;
        for _ in 0..4 {
            let _ = fx.lp.run_ready(None);
        }
        assert_eq!(
            fx.runs(),
            ["X", "D0", "D1", "X"],
            "the continuation of X kept the due place its ordinary turn had serviced"
        );
    }

    /// When the loop's epoch counter is exhausted, a stale queue entry of a
    /// retired task cannot alias the task registered in its slot with a
    /// reused epoch: the replacement runs in its own registration order,
    /// not at the place the retired task held.
    #[test]
    fn an_exhausted_epoch_counter_does_not_alias_a_stale_queue_entry() {
        let mut fx = ScriptedLoop::new();
        let past = Instant::now();
        // A is the first registration of the loop: slot 0, epoch 1.
        let a = fx.add("A", Some(vec![timer_at(past), Err("ended")]));
        let o = fx.add("O", Some(Vec::new()));
        let p = fx.add("P", Some(Vec::new()));
        assert!(fx.lp.take(&fx.shared));
        let _ = fx.lp.run_ready(None);
        assert_eq!(fx.runs(), ["A", "O", "P"]);

        // `ready` holds O, A, P and `due` holds A; a one-task pass runs A
        // from `due`, which ends, and leaves its ordinary entry behind.
        o.notify();
        a.notify();
        p.notify();
        assert!(fx.lp.take(&fx.shared));
        assert!(fx.lp.wait_with(&fx.shared, None, &|| false).is_some());
        let spent = Budget {
            time: Duration::ZERO,
            bytes: 0,
        };
        let _ = fx
            .lp
            .run_ready(Some((spent, Instant::now(), moved_bytes())));
        assert_eq!(fx.runs(), ["A"]);

        // The counter at its last value: two refused registrations take
        // `u64::MAX` and the next value, then B is registered in A's slot.
        fx.lp.next_epoch = u64::MAX;
        let _f = fx.add("F", None);
        let _g = fx.add("G", None);
        let _b = fx.add("B", Some(Vec::new()));
        assert!(fx.lp.take(&fx.shared));
        let _ = fx.lp.run_ready(None);
        assert_eq!(
            fx.runs(),
            ["O", "P", "B"],
            "a reused epoch let B run at the place of the retired A"
        );
    }
}

/// Loom harnesses of `Link::notify` against the reactor's take of the run
/// (ADR 0072): for every publication made before a notification and every
/// sleep of the reactor, the reactor never sleeps for good with the
/// publication unread. A run another thread asked is queued and not taken
/// when the producers start, so a producer's notification may coalesce
/// into it. The reactor takes the queued runs (`run_taken`), runs the task,
/// which looks at what was published, and sleeps until a run is queued.
#[cfg(all(loom, test))]
mod loom_tests {
    use super::{ASKED, run_taken, run_wanted};
    use crate::delivery_shard::loom_tests::model;
    use crate::sync::{Arc, AtomicBool, AtomicUsize, Condvar, Mutex, Ordering};
    use crate::wake::loom_tests::model_bounded;

    /// One task's `dirty` and its reactor's queue of runs.
    struct Reactor {
        dirty: super::SyncAtomicU64,
        runs: Mutex<usize>,
        queued: Condvar,
    }

    impl Reactor {
        fn new() -> Self {
            Self {
                dirty: super::SyncAtomicU64::new(0),
                runs: Mutex::new(0),
                queued: Condvar::new(),
            }
        }

        /// `Link::notify` from a thread without a hold: queues a run and
        /// wakes the reactor (`Shared::send`) unless one coalesces.
        fn notify(&self) {
            if run_wanted(&self.dirty, ASKED) {
                *self.runs.lock().unwrap() += 1;
                self.queued.notify_one();
            }
        }
    }

    /// One producer's publication followed by its notification.
    type Publish = Box<dyn FnOnce() + Send>;
    /// The task's look at what was published: how many publications it
    /// has read so far.
    type Look = Box<dyn FnMut() -> usize>;
    type Kind = fn(producers: usize, reactor: &Arc<Reactor>) -> (Vec<Publish>, Look);

    /// A flag of each producer stored with release and loaded with
    /// acquire (`ConnCore`'s outgoing flag, a cancellation).
    fn released_flag(producers: usize, reactor: &Arc<Reactor>) -> (Vec<Publish>, Look) {
        let flags: Vec<_> = (0..producers)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect();
        let publish = flags
            .iter()
            .map(|flag| {
                let (flag, reactor) = (Arc::clone(flag), Arc::clone(reactor));
                Box::new(move || {
                    flag.store(true, Ordering::Release);
                    reactor.notify();
                }) as Publish
            })
            .collect();
        let look = move || {
            flags
                .iter()
                .filter(|flag| flag.load(Ordering::Acquire))
                .count()
        };
        (publish, Box::new(look))
    }

    /// A count raised by a relaxed read-modify-write and read relaxed.
    fn relaxed_count(producers: usize, reactor: &Arc<Reactor>) -> (Vec<Publish>, Look) {
        let count = Arc::new(AtomicUsize::new(0));
        let publish = (0..producers)
            .map(|_| {
                let (count, reactor) = (Arc::clone(&count), Arc::clone(reactor));
                Box::new(move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    reactor.notify();
                }) as Publish
            })
            .collect();
        (publish, Box::new(move || count.load(Ordering::Relaxed)))
    }

    /// With two producers the exploration is bounded (`model_bounded`).
    fn publication_run(kind: Kind, producers: usize) {
        let harness = move || {
            let reactor = Arc::new(Reactor::new());
            // Another thread's run, queued and not taken yet.
            reactor.notify();
            let (publish, mut look) = kind(producers, &reactor);
            let threads: Vec<_> = publish.into_iter().map(loom::thread::spawn).collect();
            loop {
                let runs = std::mem::take(&mut *reactor.runs.lock().unwrap());
                for _ in 0..runs {
                    run_taken(&reactor.dirty);
                }
                if look() == producers {
                    break;
                }
                let mut runs = reactor.runs.lock().unwrap();
                while *runs == 0 {
                    runs = reactor.queued.wait(runs).unwrap();
                }
            }
            for thread in threads {
                thread.join().unwrap();
            }
        };
        if producers > 1 {
            model_bounded(harness);
        } else {
            model(harness);
        }
    }

    #[test]
    fn loom_link_released_flag_one_producer_is_run() {
        publication_run(released_flag, 1);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_link_released_flag_two_producers_are_run() {
        publication_run(released_flag, 2);
    }

    #[test]
    fn loom_link_relaxed_count_one_producer_is_run() {
        publication_run(relaxed_count, 1);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_link_relaxed_count_two_producers_are_run() {
        publication_run(relaxed_count, 2);
    }

    /// The core needs the room of a connection (`ConnCore::room_needed`)
    /// while a shard queues a frame on it. The task holds the first frame,
    /// queued before both, which its socket refuses at every attempt; or
    /// the socket takes it at the first, and the task goes on with the
    /// shard's. Whenever the task sleeps for good, the limit it last
    /// computed is the short one for a frame queued before the core read
    /// the queue, and the general one for a frame queued after.
    fn room_needed(first_leaves: bool, markers: usize) {
        model_bounded(move || {
            let reactor = Arc::new(Reactor::new());
            let needed = Arc::new(super::super::RoomNeeded::none());
            // The frames admitted, and whether a mark covers the second.
            let queue = Arc::new(Mutex::new((1_u64, false)));
            let done = Arc::new(AtomicUsize::new(0));
            reactor.notify();
            let mut threads = Vec::new();
            for _ in 0..markers {
                let (reactor, needed) = (Arc::clone(&reactor), Arc::clone(&needed));
                let (queue, done) = (Arc::clone(&queue), Arc::clone(&done));
                threads.push(loom::thread::spawn(move || {
                    let queued = {
                        let mut queue = queue.lock().unwrap();
                        queue.1 |= queue.0 == 2;
                        queue.0
                    };
                    needed.mark(queued);
                    done.fetch_add(1, Ordering::Release);
                    reactor.notify();
                }));
            }
            {
                let (reactor, queue) = (Arc::clone(&reactor), Arc::clone(&queue));
                let done = Arc::clone(&done);
                threads.push(loom::thread::spawn(move || {
                    queue.lock().unwrap().0 = 2;
                    done.fetch_add(1, Ordering::Release);
                    reactor.notify();
                }));
            }
            let before = u64::from(first_leaves);
            loop {
                let runs = std::mem::take(&mut *reactor.runs.lock().unwrap());
                for _ in 0..runs {
                    run_taken(&reactor.dirty);
                }
                // The attempt, then the limit the task sleeps on.
                let waits = queue.lock().unwrap().0 > before;
                let short = waits && needed.covers(before);
                if done.load(Ordering::Acquire) == markers + 1 && waits {
                    let covered = !first_leaves || queue.lock().unwrap().1;
                    if short == covered {
                        break;
                    }
                    assert!(covered, "a frame queued later has the short limit");
                }
                let mut runs = reactor.runs.lock().unwrap();
                while *runs == 0 {
                    runs = reactor.queued.wait(runs).unwrap();
                }
            }
            for thread in threads {
                thread.join().unwrap();
            }
        });
    }

    #[test]
    fn loom_a_needed_room_reaches_the_task_of_a_refused_write() {
        room_needed(false, 1);
    }

    #[test]
    fn loom_a_needed_room_covers_what_was_queued_before_it_only() {
        room_needed(true, 1);
    }

    /// The core and a shard both need the room.
    #[test]
    fn loom_two_needs_of_a_room_keep_the_later_frame() {
        room_needed(true, 2);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_a_needed_room_unfenced_mutant_fails() {
        crate::wake::loom_tests::lost_signal(
            "net::reactor::loom_tests::loom_a_needed_room_unfenced_mutant_fails",
            || {
                crate::wake::PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
                room_needed(false, 1);
            },
        );
    }

    /// The publication rule's mutant: without its fences a notification
    /// coalesces into the run asked before it, and that run's look misses
    /// the publication.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_link_released_flag_unfenced_mutant_fails() {
        crate::wake::loom_tests::lost_signal(
            "net::reactor::loom_tests::loom_link_released_flag_unfenced_mutant_fails",
            || {
                crate::wake::PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
                publication_run(released_flag, 2);
            },
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_link_relaxed_count_unfenced_mutant_fails() {
        crate::wake::loom_tests::lost_signal(
            "net::reactor::loom_tests::loom_link_relaxed_count_unfenced_mutant_fails",
            || {
                crate::wake::PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
                publication_run(relaxed_count, 2);
            },
        );
    }
}
