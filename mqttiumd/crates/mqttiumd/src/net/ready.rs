//! Which connections have something for the coordinating thread, and the wakes held for it.

use super::*;

/// Bounded-cardinality active-peer notification list shared between I/O
/// reactors and the core thread. Each peer pushes its generation at most once
/// per `activity: false -> true` transition, turning core polling from
/// O(total connections) into O(active connections).
pub(crate) struct ReadyQueue {
    pub(super) has_pending: crate::sync::AtomicBool,
    pub(super) queue: crate::sync::Mutex<Vec<u64>>,
    /// Whether something waits for the room that written messages give back
    /// (`want_room`).
    pub(super) wanted: crate::sync::AtomicBool,
    pub(crate) live: live::LiveTotals,
    /// Tests: the publications that took `queue`'s lock.
    #[cfg(test)]
    publications: AtomicUsize,
}

impl ReadyQueue {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            has_pending: crate::sync::AtomicBool::new(false),
            queue: crate::sync::Mutex::new(Vec::new()),
            wanted: crate::sync::AtomicBool::new(true),
            live: live::LiveTotals::new(),
            #[cfg(test)]
            publications: AtomicUsize::new(0),
        })
    }

    #[inline]
    pub(super) fn push(&self, id: u64) {
        if let Ok(mut queue) = self.queue.lock() {
            #[cfg(test)]
            self.publications.fetch_add(1, Ordering::Relaxed);
            queue.push(id);
            self.has_pending.store(true, Ordering::Release);
        }
    }

    #[inline]
    pub(super) fn push_batch(&self, ids: &mut Vec<u64>) {
        if ids.is_empty() {
            return;
        }
        if let Ok(mut queue) = self.queue.lock() {
            #[cfg(test)]
            self.publications.fetch_add(1, Ordering::Relaxed);
            queue.extend(ids.drain(..));
            self.has_pending.store(true, Ordering::Release);
        } else {
            ids.clear();
        }
    }

    /// Whether something waits for the room of written messages, as the core
    /// said before it slept: a report of one wakes it then. Read once the
    /// connection is listed.
    #[inline]
    pub(super) fn wanted(&self) -> bool {
        self.wanted.load(Ordering::SeqCst)
    }

    /// The core says, before it sleeps, whether something waits for the room
    /// of written messages. Returns whether a connection is listed: its
    /// report may have come before this, and woke nobody.
    ///
    /// Under the lock that lists a connection: either this finds it, or its
    /// transport reads what is said here.
    pub(crate) fn want_room(&self, wanted: bool) -> bool {
        self.queue.lock().is_ok_and(|queue| {
            self.wanted.store(wanted, Ordering::SeqCst);
            !queue.is_empty()
        })
    }

    /// What the live messages have given back, read once `want_room` has said
    /// that one waits for it.
    pub(crate) fn want_live(&self) -> mqttiumd_contract::live::Freed {
        crate::sync::fence(Ordering::SeqCst);
        self.live.freed()
    }

    /// Tests: the publications that took the lock since the last call.
    #[cfg(test)]
    pub(crate) fn take_publications_for_test(&self) -> usize {
        self.publications.swap(0, Ordering::Relaxed)
    }

    /// Whether the connection `id` is queued as ready, without taking it.
    #[cfg(test)]
    pub(crate) fn holds(&self, id: u64) -> bool {
        self.queue.lock().is_ok_and(|queue| queue.contains(&id))
    }

    pub(crate) fn drain_into(&self, out: &mut Vec<u64>) {
        if !self.has_pending.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut queue) = self.queue.lock() {
            if out.is_empty() {
                std::mem::swap(&mut *queue, out);
            } else if !queue.is_empty() {
                out.append(&mut queue);
            }
            self.has_pending.store(false, Ordering::Release);
        }
    }
}

/// Per-reactor-thread buffer holding coordinator ready-queue publications and
/// wake signals across a multi-task `Loop::run_ready` pass so multiple
/// connections in the same pass pay one `ReadyQueue` lock and one `Wake::wake`.
/// `ready` is the thread's list, kept with its array across passes; the IDs
/// it holds are those of the pass.
#[derive(Default)]
pub(super) struct CoreWakeBatch {
    pub(super) ready: Option<(Arc<ReadyQueue>, Vec<u64>)>,
    extra_ready: Vec<(Arc<ReadyQueue>, Vec<u64>)>,
    pub(super) wakes: Vec<Wake>,
    /// Signalled once the IDs are published, if room is wanted then
    /// (`ConnCore::mark_room`).
    pub(super) rooms: Vec<(Arc<ReadyQueue>, Wake)>,
}

impl CoreWakeBatch {
    /// The connection `id` is to be published into `ready`.
    pub(super) fn list(&mut self, ready: &Arc<ReadyQueue>, id: u64) {
        match &mut self.ready {
            Some((kept, ids)) if Arc::ptr_eq(kept, ready) => ids.push(id),
            // The list kept from an earlier pass holds nothing.
            Some((kept, ids)) if ids.is_empty() => {
                *kept = Arc::clone(ready);
                ids.push(id);
            }
            None => self.ready = Some((Arc::clone(ready), vec![id])),
            Some(_) => {
                let extra = &mut self.extra_ready;
                match extra.iter_mut().find(|(kept, _)| Arc::ptr_eq(kept, ready)) {
                    Some((_, ids)) => ids.push(id),
                    None => extra.push((Arc::clone(ready), vec![id])),
                }
            }
        }
    }
}

thread_local! {
    /// Fast-path flag checked by `ConnCore::mark_active` without touching the
    /// `RefCell` when a pass has at most one ready task or runs unheld.
    pub(super) static HOLDING_CORE_WAKES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether any publication or wake was buffered into `CORE_WAKES` since
    /// the last flush, letting `flush_core_wakes` skip `RefCell` borrows on
    /// empty flushes (such as pure-TLS or non-publishing turns).
    pub(super) static HAS_HELD_WAKES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(super) static CORE_WAKES: std::cell::RefCell<CoreWakeBatch> =
        std::cell::RefCell::new(CoreWakeBatch::default());
}

/// Publishes every buffered connection ID into its `ReadyQueue` strictly
/// BEFORE signalling any buffered coordinator `Wake`.
#[inline]
pub(crate) fn flush_core_wakes() {
    if !HAS_HELD_WAKES.replace(false) {
        return;
    }
    flush_core_wakes_slow();
}

#[inline(never)]
fn flush_core_wakes_slow() {
    let (extra, wakes, rooms) = CORE_WAKES.with(|cell| {
        let mut batch = cell.borrow_mut();
        // The thread's ready list and its array stay for the next pass:
        // no reference count to take and drop per pass.
        if let Some((ready, ids)) = batch.ready.as_mut() {
            ready.push_batch(ids);
        }
        (
            std::mem::take(&mut batch.extra_ready),
            std::mem::take(&mut batch.wakes),
            std::mem::take(&mut batch.rooms),
        )
    });
    for (ready, mut ids) in extra {
        ready.push_batch(&mut ids);
    }
    for wake in wakes {
        wake.wake();
    }
    for (ready, wake) in rooms {
        if ready.wanted() {
            wake.wake();
        }
    }
}

/// RAII guard for one multi-task threaded reactor `run_ready` pass. Dropping
/// it (at the end of the pass, on a `BURST_TIME`/`TURNS` yield, or during
/// panic unwind) restores the hold flag and flushes every buffered
/// `ReadyQueue` ID before waking each coordinator `Wake`.
pub(crate) struct CoreWakeHold {
    pub(super) outer: bool,
    _not_send: std::marker::PhantomData<*const ()>,
}

#[inline(never)]
pub(crate) fn hold_core_wakes() -> CoreWakeHold {
    let outer = HOLDING_CORE_WAKES.replace(true);
    CoreWakeHold {
        outer,
        _not_send: std::marker::PhantomData,
    }
}

#[inline(never)]
fn drop_core_wake_hold(outer: bool) {
    HOLDING_CORE_WAKES.set(outer);
    if !outer {
        flush_core_wakes();
    }
}

impl Drop for CoreWakeHold {
    #[inline]
    fn drop(&mut self) {
        drop_core_wake_hold(self.outer);
    }
}

/// Debug/test invariant check: no hold or buffered coordinator wake may
/// remain active when a reactor enters `wait_with`.
#[cfg(any(test, debug_assertions))]
pub(crate) fn has_held_core_wakes() -> bool {
    HOLDING_CORE_WAKES.get()
        || HAS_HELD_WAKES.get()
        || CORE_WAKES.with(|cell| {
            let batch = cell.borrow();
            batch.ready.as_ref().is_some_and(|(_, ids)| !ids.is_empty())
                || !batch.extra_ready.is_empty()
                || !batch.wakes.is_empty()
                || !batch.rooms.is_empty()
        })
}
