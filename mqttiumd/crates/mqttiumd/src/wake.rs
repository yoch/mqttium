//! One wake-up signal for the core thread.
//!
//! Producers on other threads publish their value first and call
//! [`Wake::wake`] after. The core thread performs a pass over its sources
//! and calls [`Wake::wait`] only after a pass that made no progress. A
//! signal raised at any time after the previous `wait` returned is still
//! pending when the next `wait` is entered, so a value published during a
//! pass is never left waiting for a timer.
//!
//! The pending flag makes repeated signals cheap: only the transition from
//! clear to pending takes the lock and notifies.

use std::collections::VecDeque;
use std::sync::mpsc::{RecvTimeoutError, SendError, TryRecvError, TrySendError};
use std::time::{Duration, Instant};

// Loom's primitives under `cfg(all(loom, test))` (ADR 0072): a wait on a
// `Wake` is a Loom condvar wait, which never times out, so a harness that
// loses a signal deadlocks.
use crate::sync::{
    Arc as LaneArc, AtomicBool as LaneAtomicBool, Condvar as LaneCondvar, Mutex as LaneMutex,
    Ordering as LaneOrdering,
};
use crate::sync::{Arc, AtomicBool, Condvar, Mutex, Ordering, fence};

#[derive(Clone, Debug, Default)]
pub struct Wake(Arc<Inner>);

thread_local! {
    /// This thread owns the single-owner loop (`net::reactor::install_inline`).
    static OWNER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A signal the owner raised itself since `take_owner_signal`.
    static OWNER_SIGNAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks the calling thread as the owner of the single-owner loop: a signal
/// it raises itself leaves `pending` alone, takes no lock, notifies nobody
/// and writes no eventfd, since it is not waiting. It only sets a flag of
/// its thread, which the owner's loop takes before each coordinator pass:
/// a signal raised by the transports the owner drove, consumed by the next
/// pass, does not also cost an idle wait that returns at once.
pub(crate) fn mark_owner() {
    OWNER.with(|owner| owner.set(true));
}

/// Takes the owner's own signal (single-owner mode).
pub(crate) fn take_owner_signal() -> bool {
    OWNER_SIGNAL.with(|signal| signal.replace(false))
}

/// Loom: the publication rule's fences are left out (its mutants, run in a
/// child process of their own).
#[cfg(all(loom, test))]
pub(crate) static PLANTED_UNFENCED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The fence of the publication rule (`Wake::wake`): one on the signal's
/// side before it reads the flag, one on the consumer's side after it
/// consumed a signal. `net::reactor::run_wanted` follows the same rule.
#[inline]
pub(crate) fn publication_fence() {
    #[cfg(all(loom, test))]
    if PLANTED_UNFENCED.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    fence(Ordering::SeqCst);
}

#[derive(Debug, Default)]
struct Inner {
    pending: AtomicBool,
    lock: Mutex<()>,
    ready: Condvar,
    /// Single-owner mode: interrupts the owner's `epoll_wait`.
    alert: Alert,
    /// `model-trace`: the holdings of `lock` its recorded holders counted,
    /// each bumped under `lock` (a section `wl:<n>` of a record).
    #[cfg(feature = "model-trace")]
    sections: std::sync::atomic::AtomicU64,
    /// `model-trace`: the swaps of `pending` recorded, each named
    /// `swap:<n>` for a thread that reads the signal it left.
    #[cfg(feature = "model-trace")]
    swaps: std::sync::atomic::AtomicU64,
    /// Tests: who set this signal since the last `take_sets_for_test`.
    #[cfg(test)]
    sets: std::sync::Mutex<Vec<WakeSet>>,
    /// Tests: the waits on this signal since the last `take_waits_for_test`.
    #[cfg(test)]
    waits: std::sync::Mutex<Vec<WaitRecord>>,
    /// Tests: the planted defect of model `MDeadlineWait`,
    /// `mut-flag-no-notify`: a signal sets `pending` and notifies no
    /// waiter.
    #[cfg(test)]
    planted_no_notify: std::sync::atomic::AtomicBool,
    /// Tests: the blocking calls of the condition variable so far.
    #[cfg(test)]
    blocks: std::sync::atomic::AtomicU64,
}

/// Tests: one wait on a `Wake`, by the thread that waited: what it waited
/// for and what ended it. The signal's setters are `WakeSet`s.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WaitRecord {
    pub(crate) thread: Option<String>,
    /// For a signal only (`None`), or for a signal or at most this long.
    pub(crate) bound: Option<Duration>,
    /// A signal ended it; otherwise its bound did.
    pub(crate) signalled: bool,
}

/// Tests: one call of `Wake::wake`, by the site that called it (through
/// the wrappers marked `track_caller`) and the thread that ran it.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct WakeSet {
    pub(crate) site: &'static std::panic::Location<'static>,
    /// The thread is the one that steps the actors of a replay.
    pub(crate) scheduler: bool,
    pub(crate) thread: Option<String>,
    /// It raised the signal; otherwise it coalesced into a pending one.
    pub(crate) raised: bool,
    /// The answers this call announces, as its caller declared them just
    /// before it (`announce_answers_for_test`): the effects of the replies
    /// a writer's flush transferred to the lane this wake belongs to.
    pub(crate) answers: Vec<mqttiumd_contract::ids::EffectId>,
}

#[cfg(test)]
impl std::fmt::Display for WakeSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} {}:{} on {}",
            if self.raised { "raised" } else { "coalesced" },
            self.site.file(),
            self.site.line(),
            if self.scheduler {
                "the scheduler thread".to_owned()
            } else {
                format!("thread {}", self.thread.as_deref().unwrap_or("unnamed"))
            }
        )?;
        if !self.answers.is_empty() {
            write!(f, " announcing {:?}", self.answers)?;
        }
        Ok(())
    }
}

/// The most sets a wake keeps for `take_sets_for_test`.
#[cfg(test)]
const KEPT_SETS: usize = 32;

#[cfg(test)]
thread_local! {
    /// This thread steps the actors of a replay.
    static SCHEDULER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The answers the next `Wake::wake` of this thread announces.
    static ANNOUNCED: std::cell::RefCell<Vec<mqttiumd_contract::ids::EffectId>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Tests: declares the answers the calling thread's next `Wake::wake`
/// announces, recorded with that call's `WakeSet`; the call takes them
/// whether or not it records a set.
#[cfg(test)]
pub(crate) fn announce_answers_for_test(answers: Vec<mqttiumd_contract::ids::EffectId>) {
    ANNOUNCED.with(|announced| *announced.borrow_mut() = answers);
}

/// Tests: marks the calling thread as the one that steps a replay's actors.
#[cfg(test)]
pub(crate) fn mark_scheduler_thread_for_test() {
    SCHEDULER.with(|scheduler| scheduler.set(true));
}

#[cfg(feature = "model-trace")]
impl Inner {
    /// The next section of `lock`, to be called under it.
    fn section(&self) -> String {
        format!("wl:{}", self.sections.fetch_add(1, Ordering::Relaxed) + 1)
    }

    /// The name of the next recorded swap of `pending`.
    fn swap(&self) -> crate::model_trace::Cause {
        let n = self.swaps.fetch_add(1, Ordering::Relaxed) + 1;
        crate::model_trace::Cause::Named(format!("swap:{n}"))
    }
}

/// A record of the family `reactor-wake` (`models/reactor-wake/README.md`,
/// "Trace check"), by the actor its thread was named for.
#[cfg(feature = "model-trace")]
fn wake_record(action: &'static str, obs: serde_json::Value) -> crate::model_trace::Record {
    crate::model_trace::Record::new(crate::model_trace::Actor::Thread, action, obs)
}

#[cfg(test)]
thread_local! {
    /// The planted defect of the `reactor-wake` trace check (MWake's
    /// mutant CheckOutsideLock): `wait` tests `pending` before it takes
    /// the lock and waits without testing it again.
    static PLANTED_CHECK_OUTSIDE_LOCK: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[derive(Default)]
struct Alert(std::sync::OnceLock<std::sync::Arc<dyn Fn() + Send + Sync>>);

impl std::fmt::Debug for Alert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.get().is_some() {
            "Alert(set)"
        } else {
            "Alert(none)"
        })
    }
}

/// The time left from `now` until `until`: zero once it is reached,
/// `Duration::MAX` without an instant. The served loop's wait reads it
/// immediately before it blocks (`Wake::wait_until`), and the replay
/// harness with its own clock when it decides whether a wait has ended.
pub(crate) fn wait_left(until: Option<Instant>, now: Instant) -> Duration {
    until.map_or(Duration::MAX, |until| until.saturating_duration_since(now))
}

impl Wake {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `self` and `other` signal the same waiter.
    #[inline]
    pub(crate) fn same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Tests: what set this signal since the last call, oldest first (at
    /// most `KEPT_SETS`).
    #[cfg(test)]
    pub(crate) fn take_sets_for_test(&self) -> Vec<WakeSet> {
        std::mem::take(&mut *self.0.sets.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Tests: the waits on this signal since the last call, oldest first
    /// (at most `KEPT_SETS`).
    #[cfg(test)]
    pub(crate) fn take_waits_for_test(&self) -> Vec<WaitRecord> {
        std::mem::take(&mut *self.0.waits.lock().unwrap_or_else(|e| e.into_inner()))
    }

    /// Tests: how many times a wait on this signal has blocked on its
    /// condition variable so far.
    #[cfg(test)]
    pub(crate) fn blocks_for_test(&self) -> u64 {
        self.0.blocks.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    fn record_wait(&self, timeout: Duration, signalled: bool) {
        let wait = WaitRecord {
            thread: std::thread::current().name().map(str::to_owned),
            bound: (timeout != Duration::MAX).then_some(timeout),
            signalled,
        };
        let mut waits = self.0.waits.lock().unwrap_or_else(|e| e.into_inner());
        if waits.len() == KEPT_SETS {
            waits.remove(0);
        }
        waits.push(wait);
    }

    #[cfg(test)]
    #[track_caller]
    fn record_set(&self, raised: bool, answers: Vec<mqttiumd_contract::ids::EffectId>) {
        let set = WakeSet {
            site: std::panic::Location::caller(),
            scheduler: SCHEDULER.with(std::cell::Cell::get),
            thread: std::thread::current().name().map(str::to_owned),
            raised,
            answers,
        };
        let mut sets = self.0.sets.lock().unwrap_or_else(|e| e.into_inner());
        if sets.len() == KEPT_SETS {
            sets.remove(0);
        }
        sets.push(set);
    }

    /// Whether this is the single owner's signal and the calling thread
    /// that owner: `wake` then only raises a flag of this thread.
    #[inline]
    pub(crate) fn signals_its_owner(&self) -> bool {
        self.0.alert.0.get().is_some() && OWNER.with(std::cell::Cell::get)
    }

    /// Signals the waiter. Idempotent until the waiter consumes the signal.
    #[inline]
    #[cfg_attr(test, track_caller)]
    pub fn wake(&self) {
        #[cfg(test)]
        let answers = ANNOUNCED.with(std::cell::RefCell::take);
        // Single-owner mode: the owner signalling itself is awake.
        if self.0.alert.0.get().is_some() && OWNER.with(std::cell::Cell::get) {
            OWNER_SIGNAL.with(|signal| signal.set(true));
            return;
        }
        // Recorded before the signal is raised: a reader that sees it
        // pending finds its setter.
        #[cfg(test)]
        self.record_set(!self.0.pending.load(Ordering::SeqCst), answers);
        // The publication rule, enforced here and by the consumer's fence
        // after it consumed a signal (`take_signal`): for every publication
        // P made before this call, whatever its ordering, and every sleep S
        // of the consumer preceded by a look at its sources after its last
        // consumption of a signal, either this fence comes first in the
        // single total order of the two, and the look reads P, or the
        // consumer's comes first, and the load below reads `pending`
        // cleared by that consumption or set again after it: this call
        // raises the signal, or another did, and S does not block for
        // good. No producer and no lane needs a fence of its own. Without
        // this fence the load may read a signal pending from another
        // source, coalesce, and leave P unread by the look that follows
        // the consumption of that signal.
        publication_fence();
        if !self.0.pending.load(Ordering::Relaxed) && !self.0.pending.swap(true, Ordering::SeqCst) {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Swap", serde_json::json!({ "pending": false })).send(self.0.swap())
            });
            // The waiter checks `pending` under this lock and releases it
            // only by waiting, so the notification cannot fall between its
            // check and its wait.
            let guard = self.0.lock.lock();
            #[cfg(test)]
            let notify = !self.0.planted_no_notify.load(Ordering::SeqCst);
            #[cfg(not(test))]
            let notify = true;
            if notify {
                self.0.ready.notify_one();
            }
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Notify", serde_json::json!({})).sync(self.0.section())
            });
            drop(guard);
            // After `pending` (SeqCst): see `net::reactor::inline_wait`.
            if let Some(alert) = self.0.alert.0.get() {
                alert();
            }
        } else {
            // The load or the swap read `pending` set: the signal coalesces.
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Swap", serde_json::json!({ "pending": true })).send(self.0.swap())
            });
        }
    }

    /// Plants `mut-flag-no-notify` in this signal (`planted_no_notify`).
    #[cfg(test)]
    pub(crate) fn plant_no_notify_for_test(&self) {
        self.0.planted_no_notify.store(true, Ordering::SeqCst);
    }

    /// Notifies the waiter as a signal would, without touching `pending`:
    /// frees a waiter a planted defect left blocked.
    #[cfg(test)]
    pub(crate) fn notify_for_test(&self) {
        let guard = self.0.lock.lock();
        self.0.ready.notify_all();
        drop(guard);
    }

    /// Ties the waiter's `epoll_wait` to this signal (single-owner mode).
    /// Set once; a second call is ignored.
    pub(crate) fn set_alert(&self, alert: std::sync::Arc<dyn Fn() + Send + Sync>) {
        let _ = self.0.alert.0.set(alert);
    }

    /// Whether a signal is pending (SeqCst), without consuming it.
    pub(crate) fn is_pending(&self) -> bool {
        self.0.pending.load(Ordering::SeqCst)
    }

    /// Consumes a pending signal without waiting.
    pub fn take(&self) -> bool {
        self.take_signal()
    }

    /// Consumes a pending signal: once it has, the fence of the
    /// publication rule (`Wake::wake`) orders every look that follows
    /// after the publications the signal announced.
    #[inline]
    fn take_signal(&self) -> bool {
        let taken = self.0.pending.swap(false, Ordering::SeqCst);
        if taken {
            publication_fence();
        }
        taken
    }

    /// `take`, which reads the flag before it writes it: a waiter that
    /// finds no signal pending leaves the flag's line shared with its
    /// producers. A signal raised after the read is consumed by the wait
    /// that follows, under its lock.
    #[inline]
    pub fn take_pending(&self) -> bool {
        self.0.pending.load(Ordering::Relaxed) && self.take()
    }

    /// Waits until signalled or until the instant `until` (`None`: until
    /// signalled). The time left is read from the clock immediately before
    /// each block (`wait_left`): a caller that reached `until` before it
    /// called does not block. Returns whether a signal was consumed.
    pub fn wait_until(&self, until: Option<Instant>) -> bool {
        #[cfg(test)]
        let left = wait_left(until, Instant::now());
        let signalled = self.wait_until_unrecorded(until);
        #[cfg(test)]
        self.record_wait(left, signalled);
        signalled
    }

    fn wait_until_unrecorded(&self, until: Option<Instant>) -> bool {
        let Ok(mut guard) = self.0.lock.lock() else {
            return true;
        };
        #[cfg(feature = "model-trace")]
        let mut held = String::new();
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit_in("wake", || {
            held = self.0.section();
            wake_record("Lock", serde_json::json!({})).sync(held.clone())
        });
        loop {
            if self.take_signal() {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit_in("wake", || {
                    wake_record("Check", serde_json::json!({ "pending": true })).sync(held.clone())
                });
                return true;
            }
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Check", serde_json::json!({ "pending": false })).sync(held.clone())
            });
            // No clock reading for a wait that only a signal ends.
            let remaining = match until {
                None => Duration::MAX,
                Some(_) => wait_left(until, Instant::now()),
            };
            if remaining.is_zero() {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit_in("wake", || {
                    wake_record("WaitExpired", serde_json::json!({})).sync(held.clone())
                });
                return false;
            }
            #[cfg(test)]
            self.0
                .blocks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let timed_out;
            (guard, timed_out) = match self.0.ready.wait_timeout(guard, remaining) {
                Ok((guard, result)) => (guard, result.timed_out()),
                Err(_) => return true,
            };
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                held = self.0.section();
                wake_record("Relock", serde_json::json!({ "timed_out": timed_out }))
                    .sync(held.clone())
            });
            if timed_out {
                // The check after the time-out: `Relock` above is refused.
                return self.take_signal();
            }
        }
    }

    /// Waits until signalled or until `timeout` elapsed. Returns whether a
    /// signal was consumed. A poisoned lock is treated as a signal: the
    /// caller makes another pass and observes the failure at its source.
    pub fn wait(&self, timeout: Duration) -> bool {
        #[cfg(test)]
        let signalled = if PLANTED_CHECK_OUTSIDE_LOCK.with(std::cell::Cell::get) {
            self.wait_checked_outside_lock(timeout)
        } else {
            self.wait_unrecorded(timeout)
        };
        #[cfg(not(test))]
        let signalled = self.wait_unrecorded(timeout);
        #[cfg(test)]
        self.record_wait(timeout, signalled);
        signalled
    }

    /// `wait` with `None` for a wait that only a signal ends: no time
    /// bound at all.
    pub fn wait_for(&self, bound: Option<Duration>) -> bool {
        self.wait(bound.unwrap_or(Duration::MAX))
    }

    fn wait_unrecorded(&self, timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(timeout);
        let Ok(mut guard) = self.0.lock.lock() else {
            return true;
        };
        #[cfg(feature = "model-trace")]
        let mut held = String::new();
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit_in("wake", || {
            held = self.0.section();
            wake_record("Lock", serde_json::json!({})).sync(held.clone())
        });
        loop {
            if self.take_signal() {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit_in("wake", || {
                    wake_record("Check", serde_json::json!({ "pending": true })).sync(held.clone())
                });
                return true;
            }
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Check", serde_json::json!({ "pending": false })).sync(held.clone())
            });
            let remaining = match deadline {
                Some(deadline) => deadline.saturating_duration_since(Instant::now()),
                None => timeout,
            };
            if remaining.is_zero() {
                #[cfg(feature = "model-trace")]
                crate::model_trace::emit_in("wake", || {
                    wake_record("WaitExpired", serde_json::json!({})).sync(held.clone())
                });
                return false;
            }
            guard = match self.0.ready.wait_timeout(guard, remaining) {
                Ok((guard, _result)) => {
                    #[cfg(feature = "model-trace")]
                    crate::model_trace::emit_in("wake", || {
                        held = self.0.section();
                        let timed_out = _result.timed_out();
                        wake_record("Relock", serde_json::json!({ "timed_out": timed_out }))
                            .sync(held.clone())
                    });
                    guard
                }
                Err(_) => return true,
            };
        }
    }

    /// The planted defect: `pending` is tested before the lock is taken,
    /// and the wait under the lock does not test it again (MWake's
    /// CheckOutsideLock). A signal raised between the test and the wait
    /// is lost until the timeout.
    #[cfg(test)]
    fn wait_checked_outside_lock(&self, timeout: Duration) -> bool {
        loop {
            let seen = self.0.pending.swap(false, Ordering::SeqCst);
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Check", serde_json::json!({ "pending": seen }))
            });
            if seen {
                return true;
            }
            let Ok(guard) = self.0.lock.lock() else {
                return true;
            };
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("Lock", serde_json::json!({})).sync(self.0.section())
            });
            let Ok((guard, result)) = self.0.ready.wait_timeout(guard, timeout) else {
                return true;
            };
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record(
                    "Relock",
                    serde_json::json!({ "timed_out": result.timed_out() }),
                )
                .sync(self.0.section())
            });
            drop(guard);
            if result.timed_out() {
                return false;
            }
        }
    }
}

/// The waiter a stop request must reach: the coordinator's `Wake`, once
/// the run has one. A stop sets the run's cancel flag, which every thread
/// reads where it decides to go on.
#[derive(Clone, Debug, Default)]
pub struct StopWaiter(std::sync::Arc<std::sync::Mutex<Option<Wake>>>);

impl StopWaiter {
    /// Raises the stop: sets `cancel`, then signals the installed waiter,
    /// whose wait may have no time bound. Before `install` there is none:
    /// the installer reads the flag after it (`Self::install`).
    pub fn stop(&self, cancel: &std::sync::atomic::AtomicBool) {
        cancel.store(true, std::sync::atomic::Ordering::SeqCst);
        let waiter = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .cloned();
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    /// Installs `wake` as the waiter. The caller reads its cancel flag
    /// after this returns: a stop raised before, which found no waiter, is
    /// seen there.
    pub fn install(&self, wake: &Wake) {
        let mut waiter = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *waiter = Some(wake.clone());
    }
}

#[derive(Debug)]
struct LaneInner<T> {
    queue: VecDeque<T>,
    capacity: usize,
    senders: usize,
    receiver_alive: bool,
    /// Closed to its senders by a [`LaneCloser`]: every send fails as if
    /// the receiver had gone, and what the lane holds stays for it.
    closed: bool,
    send_waiters: usize,
    recv_waiters: usize,
    /// A non-blocking send found the lane full and its sender waits on
    /// `LaneShared::space` for a place: the next receive that frees one,
    /// or the end of the lane, signals it. Set under the lock of the
    /// refusal itself, so no receive can fall between the refusal and it.
    space_owed: bool,
    /// `model-trace`: the holdings of the lane's lock its recorded holders
    /// counted (a section `ll:<n>` of a record).
    #[cfg(feature = "model-trace")]
    sections: u64,
}

#[cfg(feature = "model-trace")]
impl<T> LaneInner<T> {
    /// The next section of the lane's lock, held as `self`.
    fn section(&mut self) -> String {
        self.sections += 1;
        format!("ll:{}", self.sections)
    }
}

#[derive(Debug)]
struct LaneShared<T> {
    /// Set whenever `queue` is non-empty or all senders have dropped.
    /// Allows `try_recv` to return `Empty` without touching the mutex.
    has_items: LaneAtomicBool,
    inner: LaneMutex<LaneInner<T>>,
    not_full: LaneCondvar,
    not_empty: LaneCondvar,
    /// The waiter of a sender refused for want of room (`space_owed`).
    space: Option<Wake>,
    /// The `Wake` a signalled lane's consumer waits on: the lane's end is
    /// news it must read, as a value is.
    consumer: Option<Wake>,
    /// Tests: the planted defect of the space hand-off: a refused send
    /// owes the space in a second section of the lock, after the refusal,
    /// without looking at the lane again.
    #[cfg(test)]
    planted_late_space: std::sync::atomic::AtomicBool,
}

impl<T> LaneShared<T> {
    /// A refused send, under the lane's lock: its sender waits for space.
    #[inline]
    fn owe_space(&self, inner: &mut LaneInner<T>) {
        if self.space.is_some() {
            inner.space_owed = true;
        }
    }

    /// After the lock of a receive that freed a place or of the lane's
    /// end: signals the refused sender, if it waits.
    #[inline]
    #[cfg_attr(test, track_caller)]
    fn space_freed(&self, owed: bool) {
        if owed && let Some(space) = &self.space {
            space.wake();
        }
    }
}

/// Bounded sender without `std::sync::mpmc`'s per-message `SyncWaker` overhead.
#[derive(Debug)]
pub struct LaneSender<T> {
    shared: LaneArc<LaneShared<T>>,
}

impl<T> Clone for LaneSender<T> {
    fn clone(&self) -> Self {
        if let Ok(mut inner) = self.shared.inner.lock() {
            inner.senders += 1;
        }
        Self {
            shared: LaneArc::clone(&self.shared),
        }
    }
}

impl<T> Drop for LaneSender<T> {
    fn drop(&mut self) {
        let ended = if let Ok(mut inner) = self.shared.inner.lock() {
            inner.senders = inner.senders.saturating_sub(1);
            if inner.senders == 0 {
                self.shared.has_items.store(true, LaneOrdering::Release);
                if inner.recv_waiters > 0 {
                    self.shared.not_empty.notify_all();
                }
            }
            inner.senders == 0
        } else {
            false
        };
        // After the lock: the consumer's next pass reads the lane ended.
        if ended && let Some(consumer) = &self.shared.consumer {
            consumer.wake();
        }
    }
}

impl<T> LaneSender<T> {
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let Ok(mut inner) = self.shared.inner.lock() else {
            return Err(TrySendError::Disconnected(value));
        };
        if !inner.receiver_alive || inner.closed {
            return Err(TrySendError::Disconnected(value));
        }
        if inner.queue.len() >= inner.capacity {
            #[cfg(test)]
            if self
                .shared
                .planted_late_space
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                drop(inner);
                self.owe_space_late();
                return Err(TrySendError::Full(value));
            }
            self.shared.owe_space(&mut inner);
            return Err(TrySendError::Full(value));
        }
        inner.queue.push_back(value);
        self.shared.has_items.store(true, LaneOrdering::Release);
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit_in("wake", || {
            let queued = inner.queue.len();
            wake_record("Publish", serde_json::json!({ "queued": queued })).sync(inner.section())
        });
        let notify = inner.recv_waiters > 0;
        drop(inner);
        if notify {
            self.shared.not_empty.notify_one();
        }
        Ok(())
    }

    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let Ok(mut inner) = self.shared.inner.lock() else {
            return Err(SendError(value));
        };
        while inner.receiver_alive && !inner.closed && inner.queue.len() >= inner.capacity {
            inner.send_waiters += 1;
            inner = match self.shared.not_full.wait(inner) {
                Ok(guard) => guard,
                Err(_) => return Err(SendError(value)),
            };
            inner.send_waiters -= 1;
        }
        if !inner.receiver_alive || inner.closed {
            return Err(SendError(value));
        }
        inner.queue.push_back(value);
        self.shared.has_items.store(true, LaneOrdering::Release);
        let notify = inner.recv_waiters > 0;
        drop(inner);
        if notify {
            self.shared.not_empty.notify_one();
        }
        Ok(())
    }

    /// Moves as many items as fit from the front of `pending` into the lane
    /// under a single mutex acquisition. Returns `Some(moved)` or `None` if
    /// the receiver has dropped.
    #[inline]
    pub fn try_send_drain(&self, pending: &mut VecDeque<T>) -> Option<usize> {
        if pending.is_empty() {
            return Some(0);
        }
        let Ok(mut inner) = self.shared.inner.lock() else {
            return None;
        };
        if !inner.receiver_alive || inner.closed {
            return None;
        }
        let room = inner.capacity.saturating_sub(inner.queue.len());
        let take = room.min(pending.len());
        if take < pending.len() {
            self.shared.owe_space(&mut inner);
        }
        if take == 0 {
            return Some(0);
        }
        for _ in 0..take {
            if let Some(item) = pending.pop_front() {
                inner.queue.push_back(item);
            }
        }
        self.shared.has_items.store(true, LaneOrdering::Release);
        let notify = inner.recv_waiters > 0;
        drop(inner);
        if notify {
            self.shared.not_empty.notify_one();
        }
        Some(take)
    }
}

#[cfg(test)]
impl<T> LaneSender<T> {
    /// The planted defect (`planted_late_space`): the refused sender owes
    /// the space in a section of the lock of its own, after the refusal,
    /// and does not look at the lane again.
    fn owe_space_late(&self) {
        if let Ok(mut inner) = self.shared.inner.lock() {
            self.shared.owe_space(&mut inner);
        }
    }

    /// Plants the late registration of space (`planted_late_space`).
    #[cfg(loom)]
    pub(crate) fn plant_late_space_for_test(&self) {
        self.shared
            .planted_late_space
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Receiving half paired with [`LaneSender`] or [`Signalled`].
#[derive(Debug)]
pub struct LaneReceiver<T> {
    shared: LaneArc<LaneShared<T>>,
}

impl<T> Drop for LaneReceiver<T> {
    fn drop(&mut self) {
        let owed = if let Ok(mut inner) = self.shared.inner.lock() {
            inner.receiver_alive = false;
            inner.queue.clear();
            if inner.send_waiters > 0 {
                self.shared.not_full.notify_all();
            }
            std::mem::take(&mut inner.space_owed)
        } else {
            false
        };
        self.shared.space_freed(owed);
    }
}

impl<T> LaneReceiver<T> {
    /// Whether the lane holds an item now. Nothing is taken (tests).
    #[cfg(test)]
    #[inline]
    pub(crate) fn has_items(&self) -> bool {
        self.shared.has_items.load(LaneOrdering::Acquire)
    }

    #[inline]
    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        if !self.shared.has_items.load(LaneOrdering::Acquire) {
            return Err(TryRecvError::Empty);
        }
        let Ok(mut inner) = self.shared.inner.lock() else {
            return Err(TryRecvError::Disconnected);
        };
        if let Some(value) = inner.queue.pop_front() {
            let more = !inner.queue.is_empty() || inner.senders == 0;
            self.shared.has_items.store(more, LaneOrdering::Release);
            let notify = inner.send_waiters > 0;
            let owed = std::mem::take(&mut inner.space_owed);
            drop(inner);
            if notify {
                self.shared.not_full.notify_one();
            }
            self.shared.space_freed(owed);
            Ok(value)
        } else if inner.senders == 0 {
            Err(TryRecvError::Disconnected)
        } else {
            self.shared.has_items.store(false, LaneOrdering::Release);
            Err(TryRecvError::Empty)
        }
    }

    /// Drains up to `limit` items into `out` under one mutex acquisition.
    /// Returns `(taken, disconnected_and_empty)`.
    #[inline]
    pub fn drain_into(&self, out: &mut Vec<T>, limit: usize) -> (usize, bool) {
        if limit == 0 || !self.shared.has_items.load(LaneOrdering::Acquire) {
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                wake_record("PassNoItems", serde_json::json!({ "limit": limit }))
            });
            return (0, false);
        }
        let Ok(mut inner) = self.shared.inner.lock() else {
            return (0, true);
        };
        let take = limit.min(inner.queue.len());
        if take == 0 {
            let disconnected = inner.senders == 0;
            if !disconnected {
                self.shared.has_items.store(false, LaneOrdering::Release);
            }
            #[cfg(feature = "model-trace")]
            crate::model_trace::emit_in("wake", || {
                let action = if disconnected {
                    "PassDisconnected"
                } else {
                    "Pass"
                };
                let queued = inner.queue.len();
                wake_record(
                    action,
                    serde_json::json!({ "taken": 0, "queued": queued, "limit": limit }),
                )
                .sync(inner.section())
            });
            return (0, disconnected);
        }
        out.reserve(take);
        for _ in 0..take {
            if let Some(item) = inner.queue.pop_front() {
                out.push(item);
            }
        }
        let more = !inner.queue.is_empty() || inner.senders == 0;
        self.shared.has_items.store(more, LaneOrdering::Release);
        #[cfg(feature = "model-trace")]
        crate::model_trace::emit_in("wake", || {
            let queued = inner.queue.len();
            wake_record(
                "Pass",
                serde_json::json!({ "taken": take, "queued": queued, "limit": limit }),
            )
            .sync(inner.section())
        });
        let notify = inner.send_waiters > 0;
        let owed = std::mem::take(&mut inner.space_owed);
        drop(inner);
        if notify {
            self.shared.not_full.notify_all();
        }
        self.shared.space_freed(owed);
        (take, false)
    }

    /// Drains up to `limit` items into `out` under one mutex acquisition.
    /// Returns `(taken, disconnected_and_empty)`.
    #[inline]
    pub fn drain_into_deque(&self, out: &mut VecDeque<T>, limit: usize) -> (usize, bool) {
        if limit == 0 || !self.shared.has_items.load(LaneOrdering::Acquire) {
            return (0, false);
        }
        let Ok(mut inner) = self.shared.inner.lock() else {
            return (0, true);
        };
        let take = limit.min(inner.queue.len());
        if take == 0 {
            let disconnected = inner.senders == 0;
            if !disconnected {
                self.shared.has_items.store(false, LaneOrdering::Release);
            }
            return (0, disconnected);
        }
        out.reserve(take);
        for _ in 0..take {
            if let Some(item) = inner.queue.pop_front() {
                out.push_back(item);
            }
        }
        let more = !inner.queue.is_empty() || inner.senders == 0;
        self.shared.has_items.store(more, LaneOrdering::Release);
        let notify = inner.send_waiters > 0;
        let owed = std::mem::take(&mut inner.space_owed);
        drop(inner);
        if notify {
            self.shared.not_full.notify_all();
        }
        self.shared.space_freed(owed);
        (take, false)
    }

    /// A handle that closes this lane to its senders from another thread.
    pub fn closer(&self) -> LaneCloser<T> {
        LaneCloser {
            shared: LaneArc::clone(&self.shared),
        }
    }

    #[cfg(test)]
    pub fn try_iter(&self) -> impl Iterator<Item = T> + '_ {
        std::iter::from_fn(|| self.try_recv().ok())
    }

    /// Blocks up to `timeout` waiting for the next item (used by tests).
    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        #[cfg(all(loom, test))]
        {
            let _ = timeout;
            unimplemented!(
                "LaneReceiver::recv_timeout uses wall-clock time and is not exercised under cfg(loom)"
            )
        }
        #[cfg(not(all(loom, test)))]
        {
            let deadline = Instant::now().checked_add(timeout);
            let Ok(mut inner) = self.shared.inner.lock() else {
                return Err(RecvTimeoutError::Disconnected);
            };
            loop {
                if let Some(value) = inner.queue.pop_front() {
                    let more = !inner.queue.is_empty() || inner.senders == 0;
                    self.shared.has_items.store(more, LaneOrdering::Release);
                    let notify = inner.send_waiters > 0;
                    let owed = std::mem::take(&mut inner.space_owed);
                    drop(inner);
                    if notify {
                        self.shared.not_full.notify_one();
                    }
                    self.shared.space_freed(owed);
                    return Ok(value);
                }
                if inner.senders == 0 {
                    return Err(RecvTimeoutError::Disconnected);
                }
                let remaining = match deadline {
                    Some(d) => d.saturating_duration_since(Instant::now()),
                    None => timeout,
                };
                if remaining.is_zero() {
                    return Err(RecvTimeoutError::Timeout);
                }
                inner.recv_waiters += 1;
                let (guard, timed_out) = match self.shared.not_empty.wait_timeout(inner, remaining)
                {
                    Ok((g, res)) => (g, res.timed_out()),
                    Err(_) => return Err(RecvTimeoutError::Disconnected),
                };
                inner = guard;
                inner.recv_waiters -= 1;
                if timed_out && inner.queue.is_empty() && inner.senders > 0 {
                    return Err(RecvTimeoutError::Timeout);
                }
            }
        }
    }
}

/// Closes a lane to its senders without being its receiver: from
/// [`Self::close`] on, every send fails `Disconnected`, under the lane's
/// own lock, so a send either took its place before the close or is
/// refused. What the lane already holds stays for the receiver.
#[derive(Debug)]
pub struct LaneCloser<T> {
    shared: LaneArc<LaneShared<T>>,
}

impl<T> LaneCloser<T> {
    pub fn close(&self) {
        let owed = if let Ok(mut inner) = self.shared.inner.lock() {
            inner.closed = true;
            if inner.send_waiters > 0 {
                self.shared.not_full.notify_all();
            }
            std::mem::take(&mut inner.space_owed)
        } else {
            false
        };
        self.shared.space_freed(owed);
    }

    /// Whether the lane refuses its senders (`model-trace` records).
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.inner.lock().is_ok_and(|inner| inner.closed)
    }
}

/// A bounded FIFO lane without per-message `mpsc` waker overhead.
#[must_use]
pub fn bounded<T>(slots: usize) -> (LaneSender<T>, LaneReceiver<T>) {
    lane(slots, None, None)
}

/// `bounded`, whose sender, refused for want of room by `try_send` or
/// `try_send_drain`, is signalled on `space` once a receive frees a place
/// or the lane ends: it may wait for that with no time bound.
#[must_use]
pub fn bounded_with_space<T>(slots: usize, space: &Wake) -> (LaneSender<T>, LaneReceiver<T>) {
    lane(slots, Some(space.clone()), None)
}

fn lane<T>(
    slots: usize,
    space: Option<Wake>,
    consumer: Option<Wake>,
) -> (LaneSender<T>, LaneReceiver<T>) {
    let shared = LaneArc::new(LaneShared {
        has_items: LaneAtomicBool::new(false),
        inner: LaneMutex::new(LaneInner {
            queue: VecDeque::new(),
            capacity: slots,
            senders: 1,
            receiver_alive: true,
            closed: false,
            send_waiters: 0,
            recv_waiters: 0,
            space_owed: false,
            #[cfg(feature = "model-trace")]
            sections: 0,
        }),
        not_full: LaneCondvar::new(),
        not_empty: LaneCondvar::new(),
        space,
        consumer,
        #[cfg(test)]
        planted_late_space: std::sync::atomic::AtomicBool::new(false),
    });
    (
        LaneSender {
            shared: LaneArc::clone(&shared),
        },
        LaneReceiver { shared },
    )
}

/// The sending half of a bounded lane whose consumer is signalled after
/// each publication, so it never polls the lane on a timer.
#[derive(Debug)]
pub struct Signalled<T> {
    sender: LaneSender<T>,
    wake: Wake,
}

impl<T> Signalled<T> {
    /// Publishes without blocking. A refused value comes back intact and
    /// raises no signal.
    #[inline]
    #[cfg_attr(test, track_caller)]
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let result = self.sender.try_send(value);
        if result.is_ok() {
            self.wake.wake();
        }
        result
    }

    /// Publishes without blocking and without signalling `wake`; the caller
    /// must invoke [`Self::wake`] once the batch is enqueued.
    #[inline]
    pub fn try_send_quiet(&self, value: T) -> Result<(), TrySendError<T>> {
        self.sender.try_send(value)
    }

    /// Signals the consumer after one or more [`Self::try_send_quiet`] calls.
    #[inline]
    #[cfg_attr(test, track_caller)]
    pub fn wake(&self) {
        self.wake.wake();
    }

    /// Publishes, waiting for room.
    #[cfg_attr(test, track_caller)]
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let result = self.sender.send(value);
        if result.is_ok() {
            self.wake.wake();
        }
        result
    }
}

/// What a lane holds, read under its lock: nothing is taken or signalled.
#[cfg(test)]
fn queued_in<T>(shared: &LaneShared<T>) -> usize {
    shared.inner.lock().map_or(0, |inner| inner.queue.len())
}

#[cfg(test)]
impl<T> LaneReceiver<T> {
    /// Whether a blocking receive would return now: the lane holds an item
    /// or has no sender left. Nothing is taken.
    pub(crate) fn ready_to_receive(&self) -> bool {
        self.shared.has_items.load(LaneOrdering::Acquire)
    }
}

#[cfg(test)]
impl<T> LaneSender<T> {
    /// What the lane holds, without taking it.
    pub(crate) fn queued(&self) -> usize {
        queued_in(&self.shared)
    }
}

#[cfg(test)]
impl<T> Signalled<T> {
    /// What the lane holds, without taking it.
    pub(crate) fn queued(&self) -> usize {
        self.sender.queued()
    }
}

/// A second sender of the same lane, signalling the same consumer: what a
/// test keeps of a producer that outlives the one it copies.
#[cfg(test)]
impl<T> Clone for Signalled<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            wake: self.wake.clone(),
        }
    }
}

/// A bounded lane whose consumer waits on `wake`.
#[must_use]
pub fn signalled<T>(slots: usize, wake: &Wake) -> (Signalled<T>, LaneReceiver<T>) {
    let (sender, receiver) = lane(slots, None, Some(wake.clone()));
    (
        Signalled {
            sender,
            wake: wake.clone(),
        },
        receiver,
    )
}

/// `signalled`, whose producer, refused for want of room, is signalled on
/// `space` once the consumer frees a place (`bounded_with_space`).
#[must_use]
pub fn signalled_with_space<T>(
    slots: usize,
    wake: &Wake,
    space: &Wake,
) -> (Signalled<T>, LaneReceiver<T>) {
    let (sender, receiver) = lane(slots, Some(space.clone()), Some(wake.clone()));
    (
        Signalled {
            sender,
            wake: wake.clone(),
        },
        receiver,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    #[test]
    fn a_signal_raised_before_the_wait_is_consumed_without_waiting() {
        let wake = Wake::new();
        wake.wake();
        wake.wake();
        let started = Instant::now();
        assert!(wake.wait(Duration::from_secs(5)));
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(!wake.take());
    }

    #[test]
    fn an_unsignalled_wait_ends_at_its_timeout() {
        let wake = Wake::new();
        let started = Instant::now();
        assert!(!wake.wait(Duration::from_millis(20)));
        assert!(started.elapsed() >= Duration::from_millis(20));
    }

    #[test]
    fn a_signal_from_another_thread_ends_the_wait_early() {
        let wake = Wake::new();
        let remote = wake.clone();
        let producer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            remote.wake();
        });
        let started = Instant::now();
        assert!(wake.wait(Duration::from_secs(5)));
        assert!(started.elapsed() < Duration::from_secs(2));
        producer.join().unwrap();
    }

    /// `wait_until` ends no earlier than its instant, at once when the
    /// instant is past, and a signal raised before it, or during it, ends
    /// it at once.
    #[test]
    fn a_wait_until_an_instant_ends_at_it_or_at_a_signal() {
        let wake = Wake::new();
        let now = Instant::now();
        assert!(!wake.wait_until(Some(now + Duration::from_millis(20))));
        assert!(now.elapsed() >= Duration::from_millis(20));
        wake.wake();
        let started = Instant::now();
        assert!(wake.wait_until(Some(started + Duration::from_secs(5))));
        assert!(started.elapsed() < Duration::from_secs(1));
        let remote = wake.clone();
        let producer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            remote.wake();
        });
        let started = Instant::now();
        assert!(wake.wait_until(Some(started + Duration::from_secs(5))));
        assert!(started.elapsed() < Duration::from_secs(2));
        producer.join().unwrap();
        assert!(!wake.wait_until(Some(Instant::now())));
        let past = Instant::now();
        thread::sleep(Duration::from_millis(5));
        let started = Instant::now();
        assert!(!wake.wait_until(Some(past)));
        assert!(started.elapsed() < Duration::from_millis(5));
    }

    /// Model `MDeadlineWait`, `mut-flag-no-notify`: a waiter whose wait no
    /// time bounds (the coordinator with no deadline and no tick) is ended
    /// by a signal of another thread only because the signal notifies it.
    /// The planted defect sets `pending` and notifies nobody: the waiter
    /// sleeps over the signal; a 20 ms tick would have hidden it.
    #[test]
    fn a_waiter_with_no_time_bound_is_ended_only_by_the_notification_of_a_signal() {
        for planted in [false, true] {
            let wake = Wake::new();
            if planted {
                wake.plant_no_notify_for_test();
            }
            let waiter = wake.clone();
            let (done, ended) = std::sync::mpsc::channel();
            let sleeper = thread::spawn(move || {
                let signalled = waiter.wait_until(None);
                let _ = done.send(signalled);
            });
            // The waiter is parked before the signal is raised.
            thread::sleep(Duration::from_millis(50));
            wake.wake();
            let outcome = ended.recv_timeout(Duration::from_secs(2));
            if planted {
                assert!(
                    outcome.is_err(),
                    "the planted defect is not caught: the waiter returned {outcome:?}"
                );
                wake.notify_for_test();
                assert_eq!(ended.recv_timeout(Duration::from_secs(5)), Ok(true));
            } else {
                assert_eq!(outcome, Ok(true), "the signal did not end the wait");
            }
            sleeper.join().unwrap();
        }
        // With a time bound, the same defect costs the bound only: the
        // check after the time-out finds the signal.
        let ticked = Wake::new();
        ticked.plant_no_notify_for_test();
        let waiter = ticked.clone();
        let sleeper = thread::spawn(move || {
            waiter.wait_until(Some(Instant::now() + Duration::from_millis(200)))
        });
        thread::sleep(Duration::from_millis(50));
        ticked.wake();
        assert!(sleeper.join().unwrap(), "the bounded wait found the signal");
    }

    /// Every published item is consumed although the consumer waits with a
    /// timeout far longer than the test: a lost signal would stall it.
    #[test]
    fn no_published_item_waits_for_the_timeout() {
        const ITEMS: usize = 20_000;
        let wake = Wake::new();
        let published = Arc::new(AtomicUsize::new(0));
        let producers: Vec<_> = (0..2)
            .map(|_| {
                let wake = wake.clone();
                let published = published.clone();
                thread::spawn(move || {
                    for _ in 0..ITEMS / 2 {
                        published.fetch_add(1, Ordering::SeqCst);
                        wake.wake();
                    }
                })
            })
            .collect();
        let started = Instant::now();
        let mut consumed = 0;
        while consumed < ITEMS {
            let seen = published.load(Ordering::SeqCst);
            if seen == consumed {
                assert!(wake.wait(Duration::from_secs(30)), "a signal was lost");
            } else {
                consumed = seen;
            }
            assert!(started.elapsed() < Duration::from_secs(20));
        }
        for producer in producers {
            producer.join().unwrap();
        }
    }

    /// A sender refused for want of room is signalled on its space `Wake`
    /// by the receive that frees a place, once; a receive that frees a
    /// place nobody waited for signals nothing.
    #[test]
    fn a_refused_sender_is_signalled_once_a_place_is_freed() {
        let space = Wake::new();
        let (sender, receiver) = bounded_with_space::<u32>(2, &space);
        sender.try_send(1).unwrap();
        assert_eq!(receiver.try_recv(), Ok(1));
        assert!(!space.is_pending(), "nobody was refused");
        sender.try_send(2).unwrap();
        sender.try_send(3).unwrap();
        assert!(matches!(sender.try_send(4), Err(TrySendError::Full(4))));
        assert!(!space.is_pending(), "the refusal itself signals nothing");
        let mut taken = Vec::new();
        assert_eq!(receiver.drain_into(&mut taken, 1), (1, false));
        assert!(space.take(), "the freed place signals the refused sender");
        assert_eq!(receiver.try_recv(), Ok(3));
        assert!(!space.is_pending(), "the debt was paid once");
        // A partial batch owes the space too.
        let mut pending: VecDeque<u32> = (5..8).collect();
        assert_eq!(sender.try_send_drain(&mut pending), Some(2));
        let mut taken = VecDeque::new();
        assert_eq!(receiver.drain_into_deque(&mut taken, 2), (2, false));
        assert!(space.take(), "the drained batch signals the batch's sender");
    }

    /// The end of the lane pays the debt too: a refused sender learns it
    /// can no longer send, from a closer or from the receiver's drop.
    #[test]
    fn a_refused_sender_is_signalled_when_its_lane_ends() {
        let space = Wake::new();
        let (sender, receiver) = bounded_with_space::<u32>(1, &space);
        sender.try_send(1).unwrap();
        assert!(sender.try_send(2).is_err());
        receiver.closer().close();
        assert!(space.take(), "the close signals the refused sender");
        let (sender, receiver) = bounded_with_space::<u32>(1, &space);
        sender.try_send(1).unwrap();
        assert!(sender.try_send(2).is_err());
        drop(receiver);
        assert!(
            space.take(),
            "the receiver's drop signals the refused sender"
        );
        assert!(matches!(
            sender.try_send(2),
            Err(TrySendError::Disconnected(2))
        ));
    }

    /// A wait records what it waited for and what ended it.
    #[test]
    fn a_wait_records_its_bound_and_its_end() {
        let wake = Wake::new();
        assert!(!wake.wait(Duration::from_millis(1)));
        wake.wake();
        assert!(wake.wait_for(None));
        let waits = wake.take_waits_for_test();
        assert_eq!(waits.len(), 2);
        assert_eq!(
            (waits[0].bound, waits[0].signalled),
            (Some(Duration::from_millis(1)), false)
        );
        assert_eq!((waits[1].bound, waits[1].signalled), (None, true));
    }

    /// Runs on real threads, recorded for the trace check of MWake
    /// (`models/reactor-wake/README.md`, "Trace check"). Two producers and
    /// the consumer, each recording on its own thread; the run is ordered
    /// without a sleep: producer2 takes the lock once the consumer's first
    /// holding of it is over (it waits, nothing being published), producer1
    /// publishes and signals and stops at the lock to notify, producer2
    /// sees the signal pending (`Seen`, which receives producer1's swap),
    /// publishes, its signal coalesces, and lets the lock go (`Release`, a
    /// section of the lock): producer1 notifies the waiting consumer, which
    /// takes both values in one pass.
    #[cfg(feature = "model-trace")]
    mod trace {
        use super::*;
        use crate::model_trace::{Cause, begin_thread, emit_in, finish_thread, holding};

        const SLOTS: usize = 4;
        const BUDGET: usize = 4;
        const COMPONENTS: &[&str] = &["wake"];

        fn header(planted: &str) -> String {
            serde_json::json!({
                "schema": crate::model_trace::SCHEMA,
                "family": "reactor-wake",
                "scope": {
                    "producers": ["producer1", "producer2"],
                    "consumer": "consumer",
                    "publish_each": 1,
                    "lane_cap": SLOTS,
                    "pass_budget": BUDGET,
                    "run": "wake-two-producers-coalesced",
                    "planted": planted,
                    "from": "a fresh Wake and its empty lane, before the consumer's first pass",
                    "to": "both producers joined, the lane and the signal read",
                    "order": "real threads: per-thread order and synchronisation edges",
                },
            })
            .to_string()
        }

        /// A producer's last record: its thread's end, which the join receives.
        fn end(name: &str) {
            emit_in("wake", || {
                wake_record("End", serde_json::json!({})).send(Cause::Named(format!("exit:{name}")))
            });
        }

        fn joined(name: &str) {
            emit_in("wake", || {
                wake_record("Join", serde_json::json!({}))
                    .recv(Cause::Named(format!("exit:{name}")))
            });
        }

        fn recorded(planted: bool, name: &str) -> (Vec<u32>, Vec<String>) {
            let wake = Wake::new();
            let (lane, receiver) = signalled::<u32>(SLOTS, &wake);
            let second = lane.clone();
            // A sender kept past the run's end: the producers' senders are
            // not the last, and their drops end no lane. The end of a lane
            // (the last sender's drop signals its consumer) is outside the
            // run and outside MWake.
            let kept = lane.clone();
            let (go, started) = std::sync::mpsc::channel();
            let first = thread::spawn(move || {
                begin_thread("producer1", COMPONENTS);
                started.recv().unwrap();
                // Let go by producer2, which holds the Wake's lock.
                emit_in("wake", || {
                    wake_record("Go", serde_json::json!({})).recv(Cause::Named("go".to_owned()))
                });
                lane.try_send(1).unwrap();
                end("producer1");
                finish_thread()
            });
            let remote = wake.clone();
            let other = thread::spawn(move || {
                begin_thread("producer2", COMPONENTS);
                // The consumer's first holding of the lock is over: with
                // nothing published, it ended in the condvar's wait.
                let held = loop {
                    let guard = remote.0.lock.lock().unwrap();
                    if remote.0.sections.load(Ordering::Relaxed) >= 1 {
                        break guard;
                    }
                    drop(guard);
                    thread::yield_now();
                };
                // One section of the lock, from here to the release: every
                // record of this thread in between ran in it.
                let section = remote.0.section();
                emit_in("wake", || {
                    wake_record("Acquire", serde_json::json!({}))
                        .sync(section.clone())
                        .send(Cause::Named("go".to_owned()))
                });
                holding(Some(section.clone()));
                go.send(()).unwrap();
                while !remote.is_pending() {
                    thread::yield_now();
                }
                // The signal read is producer1's, the run's first swap.
                emit_in("wake", || {
                    wake_record("Seen", serde_json::json!({ "pending": true }))
                        .recv(Cause::Named("swap:1".to_owned()))
                });
                second.try_send(2).unwrap();
                emit_in("wake", || {
                    wake_record("Release", serde_json::json!({})).sync(section)
                });
                holding(None);
                drop(held);
                end("producer2");
                finish_thread()
            });
            begin_thread("consumer", COMPONENTS);
            if planted {
                PLANTED_CHECK_OUTSIDE_LOCK.with(|planted| planted.set(true));
            }
            let mut taken = Vec::new();
            loop {
                receiver.drain_into(&mut taken, BUDGET);
                if taken.len() == 2 {
                    break;
                }
                assert!(wake.wait(Duration::from_secs(30)), "a signal was lost");
            }
            PLANTED_CHECK_OUTSIDE_LOCK.with(|planted| planted.set(false));
            let first = first.join().unwrap();
            joined("producer1");
            let other = other.join().unwrap();
            joined("producer2");
            let queued = queued_in(&receiver.shared);
            let pending = wake.is_pending();
            emit_in("wake", || {
                wake_record(
                    "Final",
                    serde_json::json!({ "queued": queued, "pending": pending }),
                )
            });
            let mut lines = vec![header(if planted {
                "check-outside-lock"
            } else {
                "none"
            })];
            lines.extend(finish_thread());
            // After the consumer's last record: the lane ends unrecorded.
            drop(kept);
            lines.extend(first);
            lines.extend(other);
            if let Some(out) = std::env::var_os("MQTTIUMD_MODEL_TRACE_DIR") {
                let path = std::path::Path::new(&out).join(name);
                std::fs::write(&path, lines.join("\n") + "\n").unwrap();
                eprintln!("trace written to {}", path.display());
            }
            (taken, lines)
        }

        fn actions(lines: &[String], thread: &str) -> Vec<String> {
            lines[1..]
                .iter()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|row| row["thread"] == thread)
                .map(|row| row["action"].as_str().unwrap().to_owned())
                .collect()
        }

        #[test]
        fn wake_records_a_trace_of_the_reactor_wake_family() {
            let (taken, lines) = recorded(false, "wake.ndjson");
            assert_eq!(taken, [1, 2]);
            assert_eq!(
                actions(&lines, "consumer"),
                [
                    "PassNoItems",
                    "Lock",
                    "Check",
                    "Relock",
                    "Check",
                    "Pass",
                    "Join",
                    "Join",
                    "Final"
                ]
            );
            assert_eq!(
                actions(&lines, "producer1"),
                ["Go", "Publish", "Swap", "Notify", "End"]
            );
            assert_eq!(
                actions(&lines, "producer2"),
                ["Acquire", "Seen", "Publish", "Swap", "Release", "End"]
            );
        }

        #[test]
        fn wake_records_the_planted_check_outside_the_lock() {
            let (taken, lines) = recorded(true, "wake-check-outside-lock.ndjson");
            assert_eq!(taken, [1, 2]);
            assert_eq!(
                actions(&lines, "consumer"),
                [
                    "PassNoItems",
                    "Check",
                    "Lock",
                    "Relock",
                    "Check",
                    "Pass",
                    "Join",
                    "Join",
                    "Final"
                ]
            );
        }
    }
}

/// Loom harnesses of the waits with no time bound (ADR 0072). A Loom
/// condvar wait never times out, so a signal lost between a waiter's last
/// check and its sleep is a deadlock, which Loom reports. Bounds: two
/// threads, lanes of one place, two values at most; each harness has its
/// missing-recheck mutant. The publication harnesses (`publication_seen`)
/// run the consumer and two producers at most, from a signal pending.
#[cfg(all(loom, test))]
pub(crate) mod loom_tests {
    use super::*;
    use crate::delivery_shard::loom_tests::model;

    /// Set in the child process of a mutant harness (`lost_signal`).
    const CHILD: &str = "MQTTIUMD_LOOM_DEADLOCK_CHILD";

    /// A mutant harness: runs `scenario` under Loom in a child process of
    /// this test binary, which must end on Loom's deadlock report, and then
    /// panics with "lost signal". In process, the deadlock's panic unwinds
    /// through the blocked thread's lock guard, whose release needs a
    /// running thread: the process aborts, which `should_panic` cannot see.
    pub(crate) fn lost_signal(test: &str, scenario: fn()) {
        if std::env::var_os(CHILD).is_some() {
            scenario();
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture", "--test-threads", "1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains("deadlock; threads"),
            "the mutant's child did not end on a Loom deadlock: {:?}\n{stderr}",
            output.status
        );
        panic!("lost signal: Loom found the deadlock");
    }

    /// A consumer that finds its lane empty waits on the lane's `Wake`
    /// with no bound; the producer publishes one value and signals.
    fn indefinite_wait(planted: bool) {
        model(move || {
            let wake = Wake::new();
            let (lane, receiver) = signalled::<u32>(1, &wake);
            let producer = loom::thread::spawn(move || {
                lane.try_send(7).unwrap();
            });
            PLANTED_CHECK_OUTSIDE_LOCK.with(|cell| cell.set(planted));
            let mut taken = Vec::new();
            while taken.is_empty() {
                receiver.drain_into(&mut taken, 1);
                if taken.is_empty() {
                    wake.wait_for(None);
                }
            }
            PLANTED_CHECK_OUTSIDE_LOCK.with(|cell| cell.set(false));
            producer.join().unwrap();
            assert_eq!(taken, [7]);
        });
    }

    #[test]
    fn loom_indefinite_wait_sees_a_publication() {
        indefinite_wait(false);
    }

    /// MWake's CheckOutsideLock: the signal tested before the lock is
    /// taken is lost to the wait under it.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_indefinite_wait_check_outside_lock_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_indefinite_wait_check_outside_lock_mutant_fails",
            || indefinite_wait(true),
        );
    }

    /// The writer's direction: its reply lane is full, the refused send
    /// owes the space, the writer waits on its requests `Wake` with no
    /// bound, and the owner's receive of one reply signals it.
    fn reply_space(planted: bool) {
        model(move || {
            let requests = Wake::new();
            let (replies, owner) = bounded_with_space::<u32>(1, &requests);
            if planted {
                replies.plant_late_space_for_test();
            }
            replies.try_send(1).unwrap();
            let writer = loom::thread::spawn(move || {
                loop {
                    match replies.try_send(2) {
                        Ok(()) => return,
                        Err(TrySendError::Full(_)) => {
                            requests.wait_for(None);
                        }
                        Err(TrySendError::Disconnected(_)) => panic!("the owner left"),
                    }
                }
            });
            assert_eq!(owner.try_recv(), Ok(1));
            writer.join().unwrap();
            assert_eq!(owner.try_recv(), Ok(2));
        });
    }

    #[test]
    fn loom_reply_space_wakes_the_refused_writer() {
        reply_space(false);
    }

    /// The space owed in a section of the lock after the refusal, without
    /// a second look at the lane: the receive between the two frees the
    /// place unseen, and the writer sleeps for good.
    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_reply_space_late_registration_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_reply_space_late_registration_mutant_fails",
            || reply_space(true),
        );
    }

    /// The owner's direction: the owner's request lane of one place holds a
    /// request; the owner submits a second one and waits on its own `Wake`
    /// with no bound when refused; the writer's drain of the first frees
    /// the place and signals it. (The writer's own wait for a request is
    /// `indefinite_wait`.)
    fn request_space(planted: bool) {
        model(move || {
            let (requests, owner_wake) = (Wake::new(), Wake::new());
            let (lane, writer) = signalled_with_space::<u32>(1, &requests, &owner_wake);
            if planted {
                lane.sender.plant_late_space_for_test();
            }
            lane.try_send(1).unwrap();
            let owner = loom::thread::spawn(move || {
                loop {
                    match lane.try_send(2) {
                        Ok(()) => return,
                        Err(TrySendError::Full(_)) => {
                            owner_wake.wait_for(None);
                        }
                        Err(TrySendError::Disconnected(_)) => panic!("the writer left"),
                    }
                }
            });
            let mut taken = VecDeque::new();
            assert_eq!(writer.drain_into_deque(&mut taken, 1), (1, false));
            owner.join().unwrap();
            assert_eq!(writer.drain_into_deque(&mut taken, 1), (1, false));
            assert_eq!(taken, [1, 2]);
        });
    }

    #[test]
    fn loom_request_space_wakes_the_refused_owner() {
        request_space(false);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_request_space_late_registration_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_request_space_late_registration_mutant_fails",
            || request_space(true),
        );
    }

    /// One producer's publication followed by its signal (`Wake::wake`).
    type Publish = Box<dyn FnOnce() + Send>;
    /// The consumer's look at every lane of the kind: how many
    /// publications it has read so far.
    type Look = Box<dyn FnMut() -> usize>;
    /// A kind of publication the broker makes before it signals: the
    /// publish of each of `producers` producers and the consumer's look.
    type Kind = fn(producers: usize, wake: &Wake) -> (Vec<Publish>, Look);

    /// A count raised by a relaxed read-modify-write and read relaxed (a
    /// counted lane's count).
    fn relaxed_count(producers: usize, wake: &Wake) -> (Vec<Publish>, Look) {
        let count = Arc::new(crate::sync::AtomicUsize::new(0));
        let publish = (0..producers)
            .map(|_| {
                let (count, wake) = (Arc::clone(&count), wake.clone());
                Box::new(move || {
                    count.fetch_add(1, Ordering::Relaxed);
                    wake.wake();
                }) as Publish
            })
            .collect();
        (publish, Box::new(move || count.load(Ordering::Relaxed)))
    }

    /// A flag of each producer, stored with release and loaded with
    /// acquire (a pending flag, an end marker).
    fn released_flag(producers: usize, wake: &Wake) -> (Vec<Publish>, Look) {
        let flags: Vec<_> = (0..producers)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect();
        let publish = flags
            .iter()
            .map(|flag| {
                let (flag, wake) = (Arc::clone(flag), wake.clone());
                Box::new(move || {
                    flag.store(true, Ordering::Release);
                    wake.wake();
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

    /// A signalled lane of each producer: a mutex-backed queue whose
    /// consumer skips the lock while `has_items` reads clear (acquire).
    fn signalled_lane(producers: usize, wake: &Wake) -> (Vec<Publish>, Look) {
        let (lanes, receivers): (Vec<_>, Vec<_>) =
            (0..producers).map(|_| signalled::<u32>(1, wake)).unzip();
        let publish = lanes
            .into_iter()
            .map(|lane| {
                Box::new(move || {
                    lane.try_send(7).unwrap();
                }) as Publish
            })
            .collect();
        let mut taken = Vec::new();
        let look = move || {
            for receiver in &receivers {
                receiver.drain_into(&mut taken, 1);
            }
            taken.len()
        };
        (publish, Box::new(look))
    }

    /// A mutex-backed queue the consumer locks only while a count, raised
    /// relaxed before the push, reads non-zero (an acceptor's lane).
    fn counted_queue(producers: usize, wake: &Wake) -> (Vec<Publish>, Look) {
        let queue = Arc::new((
            crate::sync::AtomicUsize::new(0),
            Mutex::new(VecDeque::new()),
        ));
        let publish = (0..producers)
            .map(|_| {
                let (queue, wake) = (Arc::clone(&queue), wake.clone());
                Box::new(move || {
                    queue.0.fetch_add(1, Ordering::Relaxed);
                    queue.1.lock().unwrap().push_back(7_u32);
                    wake.wake();
                }) as Publish
            })
            .collect();
        let mut taken = 0;
        let look = move || {
            while queue.0.load(Ordering::Relaxed) != 0 {
                let Some(_) = queue.1.lock().unwrap().pop_front() else {
                    break;
                };
                queue.0.fetch_sub(1, Ordering::Relaxed);
                taken += 1;
            }
            taken
        };
        (publish, Box::new(look))
    }

    /// How the consumer sleeps after a look that found nothing new.
    #[derive(Clone, Copy)]
    enum Sleep {
        /// The coordinator's wait (`Wake::wait_until`) with no bound.
        Until,
        /// A wait for a signal only (`Wake::wait_for`).
        For,
        /// The single owner's wait (`net::reactor::inline_wait`): it marks
        /// itself sleeping, polls without blocking while a signal is
        /// pending (`Wake::is_pending`) and otherwise blocks on its
        /// eventfd, which a producer's alert writes while it sleeps; it
        /// then consumes the signal (`Wake::take_pending`).
        Inline,
    }

    /// The single owner's eventfd and `sleeping` flag (`Sleep::Inline`).
    struct Owner {
        sleeping: AtomicBool,
        readable: Mutex<bool>,
        written: Condvar,
    }

    impl Owner {
        fn new() -> Self {
            Self {
                sleeping: AtomicBool::new(false),
                readable: Mutex::new(false),
                written: Condvar::new(),
            }
        }

        /// `Shared::alert`: writes the eventfd if the owner sleeps.
        fn alert(&self) {
            if self.sleeping.load(Ordering::SeqCst) {
                *self.readable.lock().unwrap() = true;
                self.written.notify_one();
            }
        }

        /// `inline_wait`'s poll (`Shared::sleep`) and its consumption of
        /// the signal.
        fn wait(&self, wake: &Wake) {
            self.sleeping.store(true, Ordering::SeqCst);
            let pending = wake.is_pending();
            let mut readable = self.readable.lock().unwrap();
            if !pending {
                while !*readable {
                    readable = self.written.wait(readable).unwrap();
                }
            }
            *readable = false;
            drop(readable);
            self.sleeping.store(false, Ordering::SeqCst);
            let _ = wake.take_pending();
        }
    }

    /// For every publication and every sleep of its consumer: the consumer
    /// never sleeps for good with a publication it has not read. Another
    /// source's signal is pending when the producers start, so a producer's
    /// own signal may coalesce into it; the consumer looks at the lanes,
    /// sleeps after a look that found nothing new, and looks again.
    fn publication_seen(kind: Kind, producers: usize, sleep: Sleep) {
        items_seen(kind, producers, producers, true, sleep);
    }

    /// `publication_seen` for `items` publications of `producers`
    /// producers, from another source's signal pending when `prior`. With
    /// two producers the exploration is bounded (`model_bounded`).
    fn items_seen(kind: Kind, producers: usize, items: usize, prior: bool, sleep: Sleep) {
        let bound = (producers > 1).then_some(3);
        items_seen_at(kind, producers, items, prior, sleep, bound);
    }

    /// `items_seen` at the preemption bound `bound` (`None`: unbounded).
    fn items_seen_at(
        kind: Kind,
        producers: usize,
        items: usize,
        prior: bool,
        sleep: Sleep,
        bound: Option<usize>,
    ) {
        let harness = move || {
            let wake = Wake::new();
            let owner = Arc::new(Owner::new());
            if let Sleep::Inline = sleep {
                let owner = Arc::clone(&owner);
                wake.set_alert(std::sync::Arc::new(move || owner.alert()));
            }
            if prior {
                // Another source's signal, not consumed yet.
                wake.wake();
            }
            let (publish, mut look) = kind(producers, &wake);
            let threads: Vec<_> = publish.into_iter().map(loom::thread::spawn).collect();
            while look() < items {
                match sleep {
                    Sleep::Until => {
                        wake.wait_until(None);
                    }
                    Sleep::For => {
                        wake.wait_for(None);
                    }
                    Sleep::Inline => owner.wait(&wake),
                }
            }
            for thread in threads {
                thread.join().unwrap();
            }
        };
        match bound {
            Some(bound) => model_at(bound, harness),
            None => model(harness),
        }
    }

    /// `model` with a preemption bound of 3, for the harnesses with two
    /// producers: their unbounded exploration does not end within hours.
    pub(crate) fn model_bounded<F>(f: F)
    where
        F: Fn() + Sync + Send + 'static,
    {
        model_at(3, f);
    }

    /// `model` with the preemption bound `bound`.
    fn model_at<F>(bound: usize, f: F)
    where
        F: Fn() + Sync + Send + 'static,
    {
        let mut builder = loom::model::Builder::new();
        builder.max_permutations = None;
        builder.max_duration = None;
        builder.preemption_bound = Some(bound);
        builder.checkpoint_file = None;
        builder.checkpoint_interval = 20_000;
        builder.max_branches = 1_000;
        builder.check(f);
    }

    /// A mutex-backed queue gated by a relaxed count, as `counted_queue`,
    /// to which each producer publishes two items, signalling after each:
    /// its second signal may find its own first one still pending.
    fn counted_queue_twice(producers: usize, wake: &Wake) -> (Vec<Publish>, Look) {
        let queue = Arc::new((
            crate::sync::AtomicUsize::new(0),
            Mutex::new(VecDeque::new()),
        ));
        let publish = (0..producers)
            .map(|_| {
                let (queue, wake) = (Arc::clone(&queue), wake.clone());
                Box::new(move || {
                    for item in [7_u32, 8] {
                        queue.0.fetch_add(1, Ordering::Relaxed);
                        queue.1.lock().unwrap().push_back(item);
                        wake.wake();
                    }
                }) as Publish
            })
            .collect();
        let mut taken = 0;
        let look = move || {
            while queue.0.load(Ordering::Relaxed) != 0 {
                let Some(_) = queue.1.lock().unwrap().pop_front() else {
                    break;
                };
                queue.0.fetch_sub(1, Ordering::Relaxed);
                taken += 1;
            }
            taken
        };
        (publish, Box::new(look))
    }

    /// The single owner over two cycles at preemption bound 4: the
    /// interleaving that needs four preemptions (a producer paused between
    /// its raise of `pending` and its alert, the owner between its take of
    /// the signal and its look, the second producer in the middle of its
    /// publication, the owner again between its `sleeping` store and its
    /// check of `pending`) is within the bound.
    #[test]
    fn loom_inline_owner_two_cycles_at_bound_four() {
        items_seen_at(relaxed_count, 2, 2, true, Sleep::Inline, Some(4));
    }

    /// One producer, two items, no other source: the producer's second
    /// signal finds its first one pending while the consumer consumes it.
    #[test]
    fn loom_counted_queue_one_producer_two_items_are_seen() {
        items_seen(counted_queue_twice, 1, 2, false, Sleep::Until);
    }

    #[test]
    fn loom_relaxed_count_one_producer_is_seen() {
        publication_seen(relaxed_count, 1, Sleep::Until);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_relaxed_count_two_producers_are_seen() {
        publication_seen(relaxed_count, 2, Sleep::Until);
    }

    #[test]
    fn loom_released_flag_one_producer_is_seen() {
        publication_seen(released_flag, 1, Sleep::For);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_released_flag_two_producers_are_seen() {
        publication_seen(released_flag, 2, Sleep::For);
    }

    #[test]
    fn loom_signalled_lane_one_producer_is_seen() {
        publication_seen(signalled_lane, 1, Sleep::For);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_signalled_lane_two_producers_are_seen() {
        publication_seen(signalled_lane, 2, Sleep::For);
    }

    #[test]
    fn loom_counted_queue_one_producer_is_seen() {
        publication_seen(counted_queue, 1, Sleep::Until);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_counted_queue_two_producers_are_seen() {
        publication_seen(counted_queue, 2, Sleep::Until);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_inline_owner_relaxed_count_two_producers_are_seen() {
        publication_seen(relaxed_count, 2, Sleep::Inline);
    }

    /// Preemption bound 3 (`model_bounded`).
    #[test]
    fn loom_inline_owner_signalled_lane_two_producers_are_seen() {
        publication_seen(signalled_lane, 2, Sleep::Inline);
    }

    /// The publication rule's mutants (`PLANTED_UNFENCED`): without its
    /// fences a producer's signal coalesces into the pending one and the
    /// consumer sleeps with the publication unread.
    fn unfenced(kind: Kind, sleep: Sleep) {
        PLANTED_UNFENCED.store(true, std::sync::atomic::Ordering::Relaxed);
        publication_seen(kind, 2, sleep);
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_relaxed_count_unfenced_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_relaxed_count_unfenced_mutant_fails",
            || unfenced(relaxed_count, Sleep::Until),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_released_flag_unfenced_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_released_flag_unfenced_mutant_fails",
            || unfenced(released_flag, Sleep::For),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_signalled_lane_unfenced_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_signalled_lane_unfenced_mutant_fails",
            || unfenced(signalled_lane, Sleep::For),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_counted_queue_unfenced_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_counted_queue_unfenced_mutant_fails",
            || unfenced(counted_queue, Sleep::Until),
        );
    }

    #[test]
    #[should_panic(expected = "lost signal")]
    fn loom_inline_owner_unfenced_mutant_fails() {
        lost_signal(
            "wake::loom_tests::loom_inline_owner_unfenced_mutant_fails",
            || unfenced(signalled_lane, Sleep::Inline),
        );
    }
}
