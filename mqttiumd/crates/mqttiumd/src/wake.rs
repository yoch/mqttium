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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{RecvTimeoutError, SendError, TryRecvError, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::sync::{
    Arc as LaneArc, AtomicBool as LaneAtomicBool, Condvar as LaneCondvar, Mutex as LaneMutex,
    Ordering as LaneOrdering,
};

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

#[derive(Debug, Default)]
struct Inner {
    pending: AtomicBool,
    lock: Mutex<()>,
    ready: Condvar,
    /// Single-owner mode: interrupts the owner's `epoll_wait`.
    alert: Alert,
}

#[derive(Default)]
struct Alert(std::sync::OnceLock<Arc<dyn Fn() + Send + Sync>>);

impl std::fmt::Debug for Alert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.get().is_some() {
            "Alert(set)"
        } else {
            "Alert(none)"
        })
    }
}

impl Wake {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Signals the waiter. Idempotent until the waiter consumes the signal.
    #[inline]
    pub fn wake(&self) {
        // Single-owner mode: the owner signalling itself is awake.
        if self.0.alert.0.get().is_some() && OWNER.with(std::cell::Cell::get) {
            OWNER_SIGNAL.with(|signal| signal.set(true));
            return;
        }
        if !self.0.pending.load(Ordering::SeqCst) && !self.0.pending.swap(true, Ordering::SeqCst) {
            // The waiter checks `pending` under this lock and releases it
            // only by waiting, so the notification cannot fall between its
            // check and its wait.
            let guard = self.0.lock.lock();
            self.0.ready.notify_one();
            drop(guard);
            // After `pending` (SeqCst): see `net::reactor::inline_wait`.
            if let Some(alert) = self.0.alert.0.get() {
                alert();
            }
        }
    }

    /// Ties the waiter's `epoll_wait` to this signal (single-owner mode).
    /// Set once; a second call is ignored.
    pub(crate) fn set_alert(&self, alert: Arc<dyn Fn() + Send + Sync>) {
        let _ = self.0.alert.0.set(alert);
    }

    /// Whether a signal is pending (SeqCst), without consuming it.
    pub(crate) fn is_pending(&self) -> bool {
        self.0.pending.load(Ordering::SeqCst)
    }

    /// Consumes a pending signal without waiting.
    pub fn take(&self) -> bool {
        self.0.pending.swap(false, Ordering::SeqCst)
    }

    /// `wait` for a caller that read the clock at `now`, just before: the
    /// first wait lasts `timeout` and the clock is read again only after a
    /// return that was neither a signal nor the timeout. The wait may end
    /// later than `now + timeout` by the time the caller took since `now`.
    pub fn wait_from(&self, now: Instant, timeout: Duration) -> bool {
        let Ok(mut guard) = self.0.lock.lock() else {
            return true;
        };
        let deadline = now.checked_add(timeout);
        let mut remaining = timeout;
        loop {
            if self.0.pending.swap(false, Ordering::SeqCst) {
                return true;
            }
            if remaining.is_zero() {
                return false;
            }
            let timed_out;
            (guard, timed_out) = match self.0.ready.wait_timeout(guard, remaining) {
                Ok((guard, result)) => (guard, result.timed_out()),
                Err(_) => return true,
            };
            if timed_out {
                return self.0.pending.swap(false, Ordering::SeqCst);
            }
            remaining = match deadline {
                Some(deadline) => deadline.saturating_duration_since(Instant::now()),
                None => timeout,
            };
        }
    }

    /// Waits until signalled or until `timeout` elapsed. Returns whether a
    /// signal was consumed. A poisoned lock is treated as a signal: the
    /// caller makes another pass and observes the failure at its source.
    pub fn wait(&self, timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(timeout);
        let Ok(mut guard) = self.0.lock.lock() else {
            return true;
        };
        loop {
            if self.0.pending.swap(false, Ordering::SeqCst) {
                return true;
            }
            let remaining = match deadline {
                Some(deadline) => deadline.saturating_duration_since(Instant::now()),
                None => timeout,
            };
            if remaining.is_zero() {
                return false;
            }
            guard = match self.0.ready.wait_timeout(guard, remaining) {
                Ok((guard, _)) => guard,
                Err(_) => return true,
            };
        }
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
}

#[derive(Debug)]
struct LaneShared<T> {
    /// Set whenever `queue` is non-empty or all senders have dropped.
    /// Allows `try_recv` to return `Empty` without touching the mutex.
    has_items: LaneAtomicBool,
    inner: LaneMutex<LaneInner<T>>,
    not_full: LaneCondvar,
    not_empty: LaneCondvar,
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
        if let Ok(mut inner) = self.shared.inner.lock() {
            inner.senders = inner.senders.saturating_sub(1);
            if inner.senders == 0 {
                self.shared.has_items.store(true, LaneOrdering::Release);
                if inner.recv_waiters > 0 {
                    self.shared.not_empty.notify_all();
                }
            }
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
            return Err(TrySendError::Full(value));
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

/// Receiving half paired with [`LaneSender`] or [`Signalled`].
#[derive(Debug)]
pub struct LaneReceiver<T> {
    shared: LaneArc<LaneShared<T>>,
}

impl<T> Drop for LaneReceiver<T> {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.shared.inner.lock() {
            inner.receiver_alive = false;
            inner.queue.clear();
            if inner.send_waiters > 0 {
                self.shared.not_full.notify_all();
            }
        }
    }
}

impl<T> LaneReceiver<T> {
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
            drop(inner);
            if notify {
                self.shared.not_full.notify_one();
            }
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
                out.push(item);
            }
        }
        let more = !inner.queue.is_empty() || inner.senders == 0;
        self.shared.has_items.store(more, LaneOrdering::Release);
        let notify = inner.send_waiters > 0;
        drop(inner);
        if notify {
            self.shared.not_full.notify_all();
        }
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
        drop(inner);
        if notify {
            self.shared.not_full.notify_all();
        }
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
                    drop(inner);
                    if notify {
                        self.shared.not_full.notify_one();
                    }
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
        if let Ok(mut inner) = self.shared.inner.lock() {
            inner.closed = true;
            if inner.send_waiters > 0 {
                self.shared.not_full.notify_all();
            }
        }
    }

    /// Whether the lane refuses its senders (`model-trace` records).
    pub(crate) fn is_closed(&self) -> bool {
        self.shared.inner.lock().is_ok_and(|inner| inner.closed)
    }
}

/// A bounded FIFO lane without per-message `mpsc` waker overhead.
#[must_use]
pub fn bounded<T>(slots: usize) -> (LaneSender<T>, LaneReceiver<T>) {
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
        }),
        not_full: LaneCondvar::new(),
        not_empty: LaneCondvar::new(),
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
    pub fn wake(&self) {
        self.wake.wake();
    }

    /// Publishes, waiting for room.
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
    let (sender, receiver) = bounded(slots);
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

    /// `wait_from` measures its timeout from the caller's reading: it ends
    /// no earlier than `now + timeout`, and a signal raised before it, or
    /// during it, ends it at once.
    #[test]
    fn a_wait_from_a_reading_ends_at_its_timeout_or_at_a_signal() {
        let wake = Wake::new();
        let now = Instant::now();
        assert!(!wake.wait_from(now, Duration::from_millis(20)));
        assert!(now.elapsed() >= Duration::from_millis(20));
        wake.wake();
        let started = Instant::now();
        assert!(wake.wait_from(started, Duration::from_secs(5)));
        assert!(started.elapsed() < Duration::from_secs(1));
        let remote = wake.clone();
        let producer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            remote.wake();
        });
        let started = Instant::now();
        assert!(wake.wait_from(started, Duration::from_secs(5)));
        assert!(started.elapsed() < Duration::from_secs(2));
        producer.join().unwrap();
        assert!(!wake.wait_from(Instant::now(), Duration::ZERO));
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
}
