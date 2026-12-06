//! Reply permits: the room a coordinator reserves for the answer of a
//! control request before the request is accepted (lifecycle and Will
//! commands and their resolutions, receipt collections).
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
    /// A lifecycle or Will `Persist`.
    Persist,
    /// A lifecycle or Will `ResolveAndFence`.
    Resolve,
    /// A receipt collection: the coordinator's dedicated collector slot.
    Collector,
    /// An answer read with no permit: a repetition a test or a hook
    /// injected (the store answers each request it executes once).
    Duplicate,
}

impl Pool {
    pub(crate) const ALL: [Self; 4] = [
        Self::Persist,
        Self::Resolve,
        Self::Collector,
        Self::Duplicate,
    ];

    const fn index(self) -> usize {
        match self {
            Self::Persist => 0,
            Self::Resolve => 1,
            Self::Collector => 2,
            Self::Duplicate => 3,
        }
    }

    /// The permits of the pool.
    pub(crate) const fn total(self) -> usize {
        match self {
            Self::Persist => 16,
            Self::Resolve => 4,
            Self::Collector => 1,
            Self::Duplicate => 4,
        }
    }
}

/// The resolution permits one operation may hold at once: its retries
/// never take every recovery slot.
pub(crate) const RESOLVES_PER_OPERATION: usize = 2;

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
    const fn index(self) -> usize {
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
    free: [AtomicUsize; 4],
    /// The operations of the resolution permits taken, one entry each.
    resolving: Mutex<Vec<OperationId>>,
    /// The permits taken, by pool and stage (tests).
    #[cfg(test)]
    staged: [[AtomicUsize; 3]; 4],
}

impl ReplyPools {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            free: Pool::ALL.map(|pool| AtomicUsize::new(pool.total())),
            resolving: Mutex::new(Vec::with_capacity(Pool::Resolve.total())),
            #[cfg(test)]
            staged: Default::default(),
        })
    }

    /// The permits of `pool` not taken (tests).
    #[cfg(test)]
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
        self.staged[pool.index()][Stage::Request.index()].fetch_add(1, Ordering::AcqRel);
        Some(ReplyPermit {
            held: Some(Held {
                pools: Arc::clone(self),
                pool,
                stage: Stage::Request,
                operation,
            }),
        })
    }

    /// The permits of `pool` taken and now at `stage` (tests).
    #[cfg(test)]
    pub(crate) fn held(&self, pool: Pool, stage: Stage) -> usize {
        self.staged[pool.index()][stage.index()].load(Ordering::Acquire)
    }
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
    /// No permit: a request whose answer the coordinator does not retain
    /// (a delivery shard's), or a test's.
    pub const fn none() -> Self {
        Self { held: None }
    }

    /// The pool of a permit held.
    pub(crate) fn pool(&self) -> Option<Pool> {
        self.held.as_ref().map(|held| held.pool)
    }

    /// The permit moves on to `stage`.
    pub(crate) fn advance(&mut self, stage: Stage) {
        if let Some(held) = self.held.as_mut() {
            #[cfg(test)]
            {
                let staged = &held.pools.staged[held.pool.index()];
                staged[held.stage.index()].fetch_sub(1, Ordering::AcqRel);
                staged[stage.index()].fetch_add(1, Ordering::AcqRel);
            }
            held.stage = stage;
        }
    }
}

impl Drop for ReplyPermit {
    fn drop(&mut self) {
        let Some(held) = self.held.take() else {
            return;
        };
        if let Some(operation) = held.operation {
            let mut resolving = held
                .pools
                .resolving
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(index) = resolving.iter().position(|op| *op == operation) {
                resolving.swap_remove(index);
            }
        }
        #[cfg(test)]
        held.pools.staged[held.pool.index()][held.stage.index()].fetch_sub(1, Ordering::AcqRel);
        held.pools.free[held.pool.index()].fetch_add(1, Ordering::AcqRel);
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
