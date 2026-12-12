//! The single-owner mode's connection queues without their mutexes.
//!
//! With `--io-threads 0` one thread runs the reactor's loop, the
//! connections' transport turns and the coordinator: the queues between a
//! connection's task and the coordinator (`ConnCore::to_core`,
//! `ConnCore::outgoing`) and the list of ready connections (`ReadyQueue`)
//! have one user. A connection whose task runs in the loop of the thread
//! that builds it keeps its queues in a slab of that thread
//! (`LOCAL_CONNS`, `LOCAL_READY`), reached through a checked [`Slot`]: the
//! slab's index and a tag, the slab's id (one per slab, never reused) in
//! the high half and a generation in the low half. Every other connection
//! keeps a `Mutex` ([`Queue::Shared`]).
//!
//! A site holds the queue, then locks it, one line more than a mutex:
//!
//! ```text
//! let cell = self.to_core.hold();
//! let mut state = cell.lock()?;
//! ```
//!
//! `hold` borrows the slab only for the lookup (index, tag, `Rc` clone);
//! `lock` borrows the queue's `RefCell`. What a mutex would make wait
//! cannot happen here: a second lock of the same queue while the first is
//! held, which a mutex would deadlock on, panics; a slot read on another
//! thread (another slab id) or after its connection was dropped (another
//! generation) panics in every build, before any queue is touched. A slot
//! is freed only by its owner's drop (`ConnCore`, `ReadyQueue`), and its
//! value outlives any `hold` taken before (the `Rc`).
//!
//! These slabs are separate from the reactor's `OWNED`: `inline_drive`
//! holds `OWNED` borrowed while a task runs, and the task reaches its
//! queues meanwhile.

use std::cell::{RefCell, RefMut};
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard, TryLockError};

use super::{OutgoingState, ToCoreState};

/// Where a single-owner value lives: its slab's index and the tag the
/// slot carried when it was taken (`slab id << 32 | generation`, never 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Slot {
    index: u32,
    tag: u64,
}

/// The ids of the slabs, one per slab and thread, from 1.
static NEXT_SLAB: AtomicU32 = AtomicU32::new(1);

/// The panic of a slot read where it does not live.
const ELSEWHERE: &str = "a single-owner queue was reached from another thread than its owner, \
     or after its connection was dropped";

/// A slab of one thread: values reached by a [`Slot`].
pub(super) struct Slab<E> {
    /// This slab's id, taken at its first insertion; 0 before.
    id: u32,
    /// The generation of the last slot taken.
    generation: u32,
    entries: Vec<(u64, Option<E>)>,
    free: Vec<u32>,
}

impl<E> Slab<E> {
    const fn new() -> Self {
        Self {
            id: 0,
            generation: 0,
            entries: Vec::new(),
            free: Vec::new(),
        }
    }

    /// Takes a slot for `value`.
    fn insert(&mut self, value: E) -> Slot {
        if self.id == 0 {
            self.id = NEXT_SLAB.fetch_add(1, Ordering::Relaxed);
            assert_ne!(self.id, 0, "single-owner slab ids exhausted");
        }
        self.generation = self.generation.wrapping_add(1).max(1);
        let tag = u64::from(self.id) << 32 | u64::from(self.generation);
        let index = match self.free.pop() {
            Some(index) => {
                self.entries[index as usize] = (tag, Some(value));
                index
            }
            None => {
                let index = u32::try_from(self.entries.len()).expect("single-owner slab full");
                self.entries.push((tag, Some(value)));
                index
            }
        };
        Slot { index, tag }
    }

    /// The value of `slot`. Panics when the slot is not this slab's, or no
    /// longer holds the value it was taken for.
    #[inline]
    fn get(&self, slot: Slot) -> &E {
        match self.entries.get(slot.index as usize) {
            Some((tag, Some(value))) if *tag == slot.tag => value,
            _ => panic!("{ELSEWHERE}"),
        }
    }

    #[inline]
    fn get_mut(&mut self, slot: Slot) -> &mut E {
        match self.entries.get_mut(slot.index as usize) {
            Some((tag, Some(value))) if *tag == slot.tag => value,
            _ => panic!("{ELSEWHERE}"),
        }
    }

    /// Frees `slot` and hands its value back; `None` when the slot is not
    /// this slab's.
    fn remove(&mut self, slot: Slot) -> Option<E> {
        let entry = self.entries.get_mut(slot.index as usize)?;
        if entry.0 != slot.tag {
            return None;
        }
        entry.0 = 0;
        let value = entry.1.take();
        self.free.push(slot.index);
        value
    }

    /// Slots taken and not freed.
    #[cfg(test)]
    fn live(&self) -> usize {
        self.entries.len() - self.free.len()
    }
}

/// The queues of one single-owner connection, together in one allocation.
pub(super) struct OwnedConn {
    to_core: RefCell<ToCoreState>,
    outgoing: RefCell<OutgoingState>,
}

/// The ready list of a single-owner runtime (`ReadyQueue`).
#[derive(Default)]
pub(super) struct OwnedReady {
    pub(super) ids: Vec<u64>,
}

thread_local! {
    static LOCAL_CONNS: RefCell<Slab<Rc<OwnedConn>>> = const { RefCell::new(Slab::new()) };
    static LOCAL_READY: RefCell<Slab<OwnedReady>> = const { RefCell::new(Slab::new()) };
}

/// A queue of `OwnedConn`, by its type.
pub(super) trait OwnedField: Sized {
    fn of(conn: &OwnedConn) -> &RefCell<Self>;
}

impl OwnedField for ToCoreState {
    #[inline]
    fn of(conn: &OwnedConn) -> &RefCell<Self> {
        &conn.to_core
    }
}

impl OwnedField for OutgoingState {
    #[inline]
    fn of(conn: &OwnedConn) -> &RefCell<Self> {
        &conn.outgoing
    }
}

/// Places the queues of a connection in this thread's slab; both of its
/// `Queue`s carry the slot returned. Freed by `release_conn`.
pub(super) fn own_conn(to_core: ToCoreState, outgoing: OutgoingState) -> Slot {
    let conn = Rc::new(OwnedConn {
        to_core: RefCell::new(to_core),
        outgoing: RefCell::new(outgoing),
    });
    LOCAL_CONNS.with(|slab| slab.borrow_mut().insert(conn))
}

#[inline]
fn owned_conn(slot: Slot) -> Rc<OwnedConn> {
    LOCAL_CONNS.with(|slab| Rc::clone(slab.borrow().get(slot)))
}

/// Frees a connection's slot: its owner's drop. At the thread's teardown,
/// once the slab is gone, its value went with it. On another thread than
/// the slot's, a panic, unless the thread is already unwinding.
pub(super) fn release_conn(slot: Slot) {
    let conn = LOCAL_CONNS
        .try_with(|slab| slab.try_borrow_mut().map(|mut slab| slab.remove(slot)))
        .ok();
    match conn {
        // The value is dropped here, the slab no longer borrowed.
        Some(Ok(Some(conn))) => drop(conn),
        Some(Ok(None)) if !std::thread::panicking() => panic!("{ELSEWHERE}"),
        _ => {}
    }
}

/// Places a ready list in this thread's slab. Freed by `release_ready`.
pub(super) fn own_ready() -> Slot {
    LOCAL_READY.with(|slab| slab.borrow_mut().insert(OwnedReady::default()))
}

/// `f` on the ready list of `slot`.
#[inline]
pub(super) fn with_ready<R>(slot: Slot, f: impl FnOnce(&mut OwnedReady) -> R) -> R {
    LOCAL_READY.with(|slab| f(slab.borrow_mut().get_mut(slot)))
}

/// Frees a ready list's slot, as `release_conn` does.
pub(super) fn release_ready(slot: Slot) {
    let ready = LOCAL_READY
        .try_with(|slab| slab.try_borrow_mut().map(|mut slab| slab.remove(slot)))
        .ok();
    match ready {
        Some(Ok(Some(ready))) => drop(ready),
        Some(Ok(None)) if !std::thread::panicking() => panic!("{ELSEWHERE}"),
        _ => {}
    }
}

/// The connection slots of this thread not freed (tests).
#[cfg(test)]
pub(super) fn live_conns() -> usize {
    LOCAL_CONNS.with(|slab| slab.borrow().live())
}

/// One of a connection's queues: behind a mutex, or in its owner's slab.
/// The mutex is boxed: an owned connection does not carry its room.
pub(super) enum Queue<T> {
    Shared(Box<Mutex<T>>),
    Owned(Slot),
}

impl<T: OwnedField> Queue<T> {
    /// The queue, for one or more `lock`s.
    #[inline]
    pub(super) fn hold(&self) -> Hold<'_, T> {
        match self {
            Self::Shared(mutex) => Hold::Shared(mutex.as_ref()),
            Self::Owned(slot) => Hold::Owned(owned_conn(*slot), PhantomData),
        }
    }

    /// The slot of a queue in its owner's slab.
    #[inline]
    pub(super) fn owned(&self) -> Option<Slot> {
        match self {
            Self::Shared(_) => None,
            Self::Owned(slot) => Some(*slot),
        }
    }
}

/// A held queue (`Queue::hold`).
pub(super) enum Hold<'a, T> {
    Shared(&'a Mutex<T>),
    Owned(Rc<OwnedConn>, PhantomData<T>),
}

/// A mutex poisoned by a panic of a holder. An owned queue is never.
#[derive(Debug)]
pub(super) struct Poisoned;

/// The queue was busy: its lock is held, or it is already borrowed.
#[derive(Debug)]
pub(super) struct Busy;

impl<T: OwnedField> Hold<'_, T> {
    /// The queue, borrowed until the guard drops. A mutex waits for it; an
    /// owned queue already borrowed panics (a mutex would deadlock).
    #[inline]
    pub(super) fn lock(&self) -> Result<Guard<'_, T>, Poisoned> {
        match self {
            Self::Shared(mutex) => mutex.lock().map(Guard::Shared).map_err(|_| Poisoned),
            Self::Owned(conn, _) => Ok(Guard::Owned(T::of(conn).borrow_mut())),
        }
    }

    /// The queue if it is free now.
    #[inline]
    pub(super) fn try_lock(&self) -> Result<Guard<'_, T>, Busy> {
        match self {
            Self::Shared(mutex) => match mutex.try_lock() {
                Ok(guard) => Ok(Guard::Shared(guard)),
                Err(TryLockError::Poisoned(_) | TryLockError::WouldBlock) => Err(Busy),
            },
            Self::Owned(conn, _) => T::of(conn)
                .try_borrow_mut()
                .map(Guard::Owned)
                .map_err(|_| Busy),
        }
    }

    /// Tests: waits at most `timeout` on `changed` with `guard` released,
    /// as `Condvar::wait_timeout` does. An owned queue has no other thread
    /// to signal it: its owner's loop runs one pause meanwhile
    /// (`reactor::pause`), and the guard is taken again.
    #[cfg(test)]
    pub(super) fn wait_timeout<'g>(
        &'g self,
        changed: &std::sync::Condvar,
        guard: Guard<'g, T>,
        timeout: std::time::Duration,
    ) -> Result<Guard<'g, T>, Poisoned> {
        match guard {
            Guard::Shared(guard) => changed
                .wait_timeout(guard, timeout)
                .map(|(guard, _)| Guard::Shared(guard))
                .map_err(|_| Poisoned),
            Guard::Owned(guard) => {
                drop(guard);
                super::reactor::pause(timeout.min(std::time::Duration::from_millis(1)));
                self.lock()
            }
        }
    }
}

/// A locked queue (`Hold::lock`).
pub(super) enum Guard<'a, T> {
    Shared(MutexGuard<'a, T>),
    Owned(RefMut<'a, T>),
}

impl<T> Deref for Guard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        match self {
            Self::Shared(guard) => guard,
            Self::Owned(guard) => guard,
        }
    }
}

impl<T> DerefMut for Guard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        match self {
            Self::Shared(guard) => guard,
            Self::Owned(guard) => guard,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        Connection, Parser, ReadyQueue, Task, Watermark, open_on, reactor::Reactors,
    };
    use super::*;
    use crate::session_time::SystemClock;
    use crate::wake::Wake;
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;

    /// A connected pair: the broker's side, then the peer's.
    fn sockets() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (server, peer)
    }

    /// A transport of `pool` with its task registered, as the broker
    /// spawns one, and its peer.
    fn spawn(pool: &Reactors) -> (Connection, TcpStream) {
        let (server, peer) = sockets();
        let (core, connection) = open_on(pool, server, Wake::new(), None, false).unwrap();
        let task = Task {
            core: Arc::clone(&core),
            clock: Arc::new(SystemClock::new().unwrap()),
            leftover: None,
            parser: Parser::default(),
            stalled: None,
            active: None,
            read_owed: true,
            short_rests: true,
            may_hold_wakes: true,
            watermark: Watermark::default(),
            paused: None,
        };
        pool.register(&core.link, Box::new(task));
        (connection, peer)
    }

    fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    }

    /// Only a connection whose task runs in the loop of the thread that
    /// builds it keeps its queues in that thread's slab: one slot for
    /// both, freed when the last reference to the connection drops. A
    /// connection of a pool with reactor threads, or built on a thread
    /// that does not own the pool's loop, keeps its mutexes.
    #[test]
    fn only_a_connection_of_the_owners_own_loop_keeps_its_queues_in_its_slab() {
        let threads = Reactors::new(1).unwrap();
        let (shared, _peer) = spawn(&threads);
        assert!(shared.core.to_core.owned().is_none());
        assert!(shared.core.outgoing.owned().is_none());
        let owner = Reactors::inline_for_test();
        let before = live_conns();
        let (connection, _owned_peer) = spawn(&owner.0);
        // The loop takes the task in (until then its registration holds it).
        owner.pass(std::time::Duration::ZERO);
        let slot = connection
            .core
            .to_core
            .owned()
            .expect("an owned connection");
        assert_eq!(connection.core.outgoing.owned(), Some(slot));
        assert_eq!(live_conns(), before + 1);
        // Another thread does not own this loop: what it builds for it is
        // shared (`open_on` asks `owned_here`).
        let pool = &owner.0;
        assert!(pool.owned_here());
        std::thread::scope(|scope| {
            assert!(!scope.spawn(|| pool.owned_here()).join().unwrap());
        });
        assert!(!threads.owned_here());
        // The slot is freed by the connection's drop only: the task's
        // reference keeps it while the loop holds the task.
        let core = Arc::clone(&connection.core);
        drop(connection);
        assert_eq!(live_conns(), before + 1);
        drop(owner);
        assert!(core.outgoing_is_empty(), "the queues outlived their loop");
        drop(core);
        assert_eq!(live_conns(), before);
        drop(shared);
    }

    /// A queue in its owner's slab reached from another thread panics, in
    /// release builds too, before any queue is touched: never another
    /// connection's queue, never a data race. The owner's queue is intact.
    #[test]
    fn a_queue_reached_from_another_thread_panics_and_is_left_intact() {
        let owner = Reactors::inline_for_test();
        let (connection, _peer) = spawn(&owner.0);
        // A connection of the other thread's own loop at the same index.
        let core = Arc::clone(&connection.core);
        let outcome = std::thread::spawn(move || {
            let other = Reactors::inline_for_test();
            let (_local, _peer) = spawn(&other.0);
            core.outgoing_is_empty()
        })
        .join();
        let payload = outcome.expect_err("another thread read an owned queue");
        assert!(
            panic_message(&*payload).contains("another thread"),
            "{}",
            panic_message(&*payload)
        );
        let ready = ReadyQueue::owned();
        ready.push(7);
        let ready_elsewhere = Arc::clone(&ready);
        let outcome = std::thread::spawn(move || ready_elsewhere.holds(7)).join();
        assert!(outcome.is_err(), "another thread read an owned ready list");
        let mut ids = Vec::new();
        ready.drain_into(&mut ids);
        assert_eq!(ids, [7]);
        assert!(connection.core.outgoing_is_empty());
        drop(connection);
        drop(owner);
    }

    /// A slot read after its connection dropped panics, even once another
    /// connection holds the same index.
    #[test]
    fn a_slot_of_a_dropped_connection_panics() {
        let owner = Reactors::inline_for_test();
        let (connection, _peer) = spawn(&owner.0);
        owner.pass(std::time::Duration::ZERO);
        let slot = connection.core.to_core.owned().unwrap();
        drop(connection);
        drop(owner);
        let stale: Queue<ToCoreState> = Queue::Owned(slot);
        let owner = Reactors::inline_for_test();
        let (successor, _peer) = spawn(&owner.0);
        assert_eq!(
            successor.core.to_core.owned().map(|s| s.index),
            Some(slot.index)
        );
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(stale.hold());
        }));
        assert!(
            outcome.is_err(),
            "a stale slot reached its successor's queues"
        );
        drop(successor);
        drop(owner);
    }

    /// Where a mutex would deadlock, a second lock of an owned queue held
    /// panics; a second try finds it busy, as a held mutex does.
    #[test]
    fn a_nested_lock_of_an_owned_queue_panics_and_a_try_finds_it_busy() {
        let owner = Reactors::inline_for_test();
        let (connection, _peer) = spawn(&owner.0);
        let lanes = connection.core.to_core.hold();
        let held = lanes.lock().unwrap();
        assert!(connection.core.to_core.hold().try_lock().is_err());
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(connection.core.to_core.hold().lock());
        }));
        assert!(outcome.is_err(), "a nested lock went through");
        drop(held);
        assert!(lanes.try_lock().is_ok());
        drop(lanes);
        drop(connection);
        drop(owner);
    }

    thread_local! {
        static KEPT: RefCell<Option<Arc<super::super::ConnCore>>> = const { RefCell::new(None) };
    }

    /// A thread that ends with owned connections still referenced (by its
    /// loop's tasks, by another thread-local) tears down cleanly whatever
    /// the order of its thread-locals' destructors: a connection dropped
    /// after the slab finds it gone (`try_with`), one dropped before frees
    /// its slot.
    #[test]
    fn a_thread_that_ends_with_owned_connections_tears_down_cleanly() {
        std::thread::spawn(|| {
            let owner = Reactors::inline_for_test();
            let (connection, peer) = spawn(&owner.0);
            owner.pass(std::time::Duration::ZERO);
            KEPT.with(|kept| *kept.borrow_mut() = Some(Arc::clone(&connection.core)));
            // The task stays in the loop, the loop in its thread-local.
            std::mem::forget(owner);
            drop(connection);
            drop(peer);
        })
        .join()
        .expect("the thread's teardown panicked");
    }

    #[test]
    fn a_slot_of_another_slab_or_generation_is_refused() {
        let mut slab = Slab::new();
        let first = slab.insert(1u8);
        assert_eq!(*slab.get(first), 1);
        assert_eq!(slab.remove(first), Some(1));
        let second = slab.insert(2u8);
        // The index is reused, the generation is not.
        assert_eq!(second.index, first.index);
        assert_ne!(second.tag, first.tag);
        let stale = std::panic::catch_unwind(|| *slab.get(first));
        assert!(stale.is_err(), "a freed slot read its successor's value");
        let mut other = Slab::new();
        let foreign = other.insert(3u8);
        assert_eq!(foreign.index, second.index);
        assert_ne!(foreign.tag >> 32, second.tag >> 32, "two slabs share an id");
        let wrong = std::panic::catch_unwind(|| *slab.get(foreign));
        assert!(
            wrong.is_err(),
            "a slot of another slab read this slab's value"
        );
        assert_eq!(slab.remove(foreign), None);
        assert_eq!(slab.live(), 1);
    }
}
