//! Reply permits: the room a coordinator reserves for the answer of a
//! control request before the request is accepted (lifecycle commands and
//! their resolutions, receipt collections), and for the page
//! of a read of a session's stored work before the core emits the read.
//!
//! A permit is taken from its coordinator's pool before the request is
//! sent, moves with the request to the writer, from the writer into the
//! answer, and from the answer into the coordinator's input, and returns
//! to its pool when it is dropped: when the input is disposed of (applied,
//! absorbed or discarded), or wherever a request or an answer is dropped
//! instead (a refused send, a writer that discards an answer). It is
//! returned exactly once because it is moved, never copied: a clone of an
//! answer (a test's or a hook's repetition) carries an empty permit.
//!
//! Each answer that becomes an input of the coordinator's control lane
//! holds a permit, so the lane's answers are bounded by the pools and the
//! coordinator reads every answer as it comes, whatever the lane holds:
//! the one that releases refused inputs is never left unread behind them.

use mqttiumd_contract::ids::OperationId;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The pools of one coordinator.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Pool {
    /// A lifecycle `Persist`.
    Persist,
    /// A lifecycle `ResolveAndFence`.
    Resolve,
    /// A receipt collection: the coordinator's dedicated collector slot.
    Collector,
    /// An answer read with no permit: a repetition a test or a hook
    /// injected (the store answers each request it executes once).
    Duplicate,
    /// The page of a read of a session's stored work (`LoadWork`), taken
    /// before the core emits the read and held by the coordinator through
    /// the outbox, the writer, the queued page and its park, returned at
    /// the page's disposition. The coordinator admits at most
    /// `Limits::in_flight` of them at once; the pool's total keeps the
    /// pages inside the writer's reply storage with one place left over
    /// for the other answers.
    Page,
}

impl Pool {
    pub(crate) const ALL: [Self; 5] = [
        Self::Persist,
        Self::Resolve,
        Self::Collector,
        Self::Duplicate,
        Self::Page,
    ];

    const fn index(self) -> usize {
        match self {
            Self::Persist => 0,
            Self::Resolve => 1,
            Self::Collector => 2,
            Self::Duplicate => 3,
            Self::Page => 4,
        }
    }

    /// The permits of the pool.
    pub(crate) const fn total(self) -> usize {
        match self {
            Self::Persist => mqttiumd_core::owner::MAX_CONCURRENT_SESSION_OPENS,
            Self::Resolve => 4,
            Self::Collector => 1,
            Self::Duplicate => 4,
            Self::Page => crate::writer::QUEUE - 1,
        }
    }
}

/// The resolution permits one operation may hold at once: its retries
/// never take every recovery slot.
pub(crate) const RESOLVES_PER_OPERATION: usize = 2;

// Every resolution permit taken names its operation in the room the core
// reads (`ReplyPools::resolution_room`).
const _: () = assert!(Pool::Resolve.total() <= mqttiumd_core::owner::PROMPT_OPEN_RESOLUTIONS);

/// Where a permit is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Stage {
    /// In a request, sent or about to be.
    Request,
    /// In the writer's answer.
    Reply,
    /// Held by an input of the coordinator.
    Input,
}

impl Stage {
    #[cfg(test)]
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Request => 0,
            Self::Reply => 1,
            Self::Input => 2,
        }
    }
}

/// The pools of one coordinator, shared with the writer's thread, where
/// a permit may be dropped.
pub(crate) struct ReplyPools {
    free: [AtomicUsize; 5],
    /// The operations of the resolution permits taken, one entry each.
    resolving: Mutex<Vec<OperationId>>,
    /// The permits free and taken, by pool and stage, under one lock so a
    /// check reads them consistently while the writer's thread moves or
    /// drops a permit (tests).
    #[cfg(test)]
    ledger: Mutex<Ledger>,
}

impl ReplyPools {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            free: Pool::ALL.map(|pool| AtomicUsize::new(pool.total())),
            resolving: Mutex::new(Vec::with_capacity(Pool::Resolve.total())),
            #[cfg(test)]
            ledger: Mutex::new(Ledger {
                free: Pool::ALL.map(Pool::total),
                staged: [[0; 3]; 5],
            }),
        })
    }

    /// The permits of `pool` not taken. A permit returned while this
    /// reads may be missed, never counted twice.
    pub(crate) fn free(&self, pool: Pool) -> usize {
        self.free[pool.index()].load(Ordering::Acquire)
    }

    /// A permit of `pool` for a request, if one is free; a resolution
    /// names its operation, which may hold at most
    /// `RESOLVES_PER_OPERATION` of them.
    pub(crate) fn take(
        self: &Arc<Self>,
        pool: Pool,
        operation: Option<OperationId>,
    ) -> Option<ReplyPermit> {
        let mut resolving = if pool == Pool::Resolve {
            let resolving = self
                .resolving
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(operation) = operation
                && resolving.iter().filter(|held| **held == operation).count()
                    >= RESOLVES_PER_OPERATION
            {
                return None;
            }
            Some(resolving)
        } else {
            None
        };
        self.free[pool.index()]
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
                free.checked_sub(1)
            })
            .ok()?;
        let operation = operation.filter(|_| pool == Pool::Resolve);
        if let (Some(resolving), Some(operation)) = (resolving.as_mut(), operation) {
            resolving.push(operation);
        }
        #[cfg(test)]
        {
            let mut ledger = self.ledger();
            ledger.free[pool.index()] -= 1;
            ledger.staged[pool.index()][Stage::Request.index()] += 1;
        }
        Some(ReplyPermit {
            held: Some(Held {
                pools: Arc::clone(self),
                pool,
                stage: Stage::Request,
                operation,
            }),
        })
    }

    /// The room left for the answers of resolutions, as the core plans
    /// them (`Owner::set_resolution_room`): the free resolution permits
    /// and the operation of each one taken. A permit returned while this
    /// reads may be missed (its operation leaves the list before the
    /// permit is free), never counted twice: the room read is never more
    /// than the room there is.
    pub(crate) fn resolution_room(&self) -> mqttiumd_core::owner::ResolutionRoom {
        let resolving = self
            .resolving
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut held = [None; mqttiumd_core::owner::PROMPT_OPEN_RESOLUTIONS];
        for (slot, operation) in held.iter_mut().zip(resolving.iter()) {
            *slot = Some(*operation);
        }
        mqttiumd_core::owner::ResolutionRoom {
            free: self.free[Pool::Resolve.index()].load(Ordering::Acquire),
            per_operation: RESOLVES_PER_OPERATION,
            held,
        }
    }

    /// The permits of `pool`, read together: free, then held at each
    /// stage (request, answer, input). Tests.
    #[cfg(test)]
    pub(crate) fn counts(&self, pool: Pool) -> (usize, [usize; 3]) {
        let ledger = self.ledger();
        (ledger.free[pool.index()], ledger.staged[pool.index()])
    }

    #[cfg(test)]
    fn ledger(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.ledger
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// `ReplyPools::ledger` (tests).
#[cfg(test)]
struct Ledger {
    free: [usize; 5],
    staged: [[usize; 3]; 5],
}

struct Held {
    pools: Arc<ReplyPools>,
    pool: Pool,
    stage: Stage,
    operation: Option<OperationId>,
}

/// The room reserved for one answer, or none (`ReplyPermit::none`).
pub struct ReplyPermit {
    held: Option<Held>,
}

impl ReplyPermit {
    /// No permit: a request whose answer the coordinator does not retain, or a
    /// test's.
    pub const fn none() -> Self {
        Self { held: None }
    }

    /// The pool of a permit held.
    pub(crate) fn pool(&self) -> Option<Pool> {
        self.held.as_ref().map(|held| held.pool)
    }

    /// The stage of a permit held (tests).
    #[cfg(test)]
    pub(crate) fn stage(&self) -> Option<Stage> {
        self.held.as_ref().map(|held| held.stage)
    }

    /// The permit moves on to `stage`.
    pub(crate) fn advance(&mut self, stage: Stage) {
        if let Some(held) = self.held.as_mut() {
            #[cfg(test)]
            {
                let mut ledger = held.pools.ledger();
                let staged = &mut ledger.staged[held.pool.index()];
                staged[held.stage.index()] -= 1;
                staged[stage.index()] += 1;
            }
            held.stage = stage;
        }
    }
}

impl Drop for ReplyPermit {
    /// Most steps have no permit to give back: only the question is in line.
    #[inline]
    fn drop(&mut self) {
        if let Some(held) = self.held.take() {
            held.give_back();
        }
    }
}

impl Held {
    #[inline(never)]
    fn give_back(self) {
        if let Some(operation) = self.operation {
            let mut resolving = self
                .pools
                .resolving
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(index) = resolving.iter().position(|op| *op == operation) {
                resolving.swap_remove(index);
            }
        }
        #[cfg(test)]
        {
            let mut ledger = self.pools.ledger();
            ledger.staged[self.pool.index()][self.stage.index()] -= 1;
            ledger.free[self.pool.index()] += 1;
        }
        self.pools.free[self.pool.index()].fetch_add(1, Ordering::AcqRel);
    }
}

/// A copy of an answer carries no permit: only the original returns it.
impl Clone for ReplyPermit {
    fn clone(&self) -> Self {
        Self::none()
    }
}

impl std::fmt::Debug for ReplyPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.held {
            Some(held) => write!(f, "ReplyPermit({:?}, {:?})", held.pool, held.stage),
            None => f.write_str("ReplyPermit(none)"),
        }
    }
}
