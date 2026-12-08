//! The work some transitions do, reported to an observer.
//!
//! An owner reports to `Unobserved`, which does nothing, and no transition
//! reads what it reported: nothing is decided on it. A test installs an
//! observer of its own to show that the cost of one event does not grow
//! with unrelated state.

/// A unit of work an observer is told about.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Work {
    /// A slot examined because a connection closed.
    ClosedSlot,
    /// A slot examined because a connection was bound to its session or
    /// unbound from it.
    BindingSlotExamined,
    /// A route read while the routes of a retired session are removed.
    RouteInspected,
    /// A route moved to its new place while those routes are removed.
    RouteMoved,
    /// One rebuild of the route indexes, which reads the whole table.
    RouteIndexRebuilt,
    /// A delivery examined for the held QoS 0 messages a close or a shard
    /// transition drops.
    ReadyRowExamined,
}

/// Told the work a transition did.
pub(crate) trait WorkObserver: core::fmt::Debug + Send + Sync {
    fn note(&self, work: Work, amount: usize);
}

/// The observer of an owner no test watches.
#[derive(Debug)]
pub(crate) struct Unobserved;

impl WorkObserver for Unobserved {
    #[inline]
    fn note(&self, _work: Work, _amount: usize) {}
}
