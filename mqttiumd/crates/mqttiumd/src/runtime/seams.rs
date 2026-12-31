//! What a test changes, or counts, in the coordinator of its own thread.
#[cfg(test)]
use super::*;

#[cfg(test)]
thread_local! {
    /// Whether the core of this thread's coordinator emits resolutions
    /// without room for their answers, as before the room was told: a
    /// test's way to a resolution that waits in the box.
    pub(super) static RESOLUTIONS_UNBOUNDED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Whether `Runtime::settled` of this thread judges the state instead of
    /// keeping every confirming pass: set only by the tests of the wait
    /// decision, which use no std-channel peer.
    pub(super) static SETTLES_IN_TESTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the coordinator of this thread
    /// waits without the 20 ms tick, as the product does: the default.
    /// `MQTTIUMD_CAPPED_IDLE=1` puts the tick back for a comparison.
    pub(crate) static UNCAPPED_IDLE: std::cell::Cell<bool> =
        std::cell::Cell::new(!std::env::var_os("MQTTIUMD_CAPPED_IDLE").is_some_and(|v| v == "1"));
    /// In the uncapped mode, the waits of this thread's coordinators by
    /// what bounded them: the obligation that kept the tick, `deadline`
    /// for a core deadline alone, `signal` for none.
    pub(crate) static WAIT_BOUNDS: std::cell::RefCell<std::collections::BTreeMap<&'static str, usize>> =
        const { std::cell::RefCell::new(std::collections::BTreeMap::new()) };
    /// The retries of deferred packets of this thread refused again
    /// (`Runtime::defer` of a retried packet).
    pub(super) static DEFERRED_RETRIES_REFUSED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
    /// The sessions of this thread's coordinator that had a work turn, in order.
    pub(super) static WORK_TURNS: std::cell::RefCell<Vec<SessionId>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// The step budget of this thread's last drain: as it started, and as
    /// it ended (`Runtime::drain_inputs`).
    pub(super) static DRAIN_BUDGET: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
    /// The places the end of this thread's passes walked to find the
    /// connections whose deadlines it arms (`Runtime::settle_peer_deadlines`).
    pub(crate) static SETTLE_WALKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The rows of the tables this thread visited for the connections, the
    /// sessions and the deadlines that end, and for the stop
    /// (`note_end_visited`).
    pub(crate) static END_VISITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Whether the coordinator of this thread skips a message-expiry sweep
    /// its store reports empty, as the product does: set only by the tests
    /// of that decision. Other tests keep every sweep.
    pub(super) static SKIPS_EMPTY_SWEEPS_IN_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Whether the coordinator of this thread throttles receipt
    /// maintenance as the product does: set only by the tests of that
    /// decision. Other tests flush it at once.
    pub(super) static THROTTLES_MAINTENANCE_IN_TESTS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// `rows` of a table are visited because a connection, a session or a
/// deadline ends, or because the broker stops: tests count them, the
/// product does nothing.
#[inline(always)]
pub(crate) fn note_end_visited(rows: usize) {
    #[cfg(test)]
    END_VISITED.with(|visited| visited.set(visited.get() + rows as u64));
    #[cfg(not(test))]
    let _ = rows;
}

/// Whether receipt maintenance waits for a tick after the last flush
/// unless it is urgent: always in the product, and in a test only when it
/// asked for the product's decision. Other tests flush it at once.
#[inline(always)]
pub(super) fn throttles_maintenance() -> bool {
    #[cfg(test)]
    {
        THROTTLES_MAINTENANCE_IN_TESTS.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        !cfg!(feature = "test-hooks")
    }
}

/// Whether an empty message-expiry sweep may be skipped: always in the
/// product, and in a test only when it asked for the product's decision.
#[inline(always)]
pub(super) fn skips_empty_message_expiry_sweeps() -> bool {
    #[cfg(test)]
    {
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(std::cell::Cell::get)
    }
    #[cfg(not(test))]
    {
        !cfg!(feature = "test-hooks")
    }
}

#[cfg(test)]
thread_local! {
    /// A defect a test plants in the runtime of its thread: an undecided
    /// answer of a lifecycle command is applied as a refusal.
    pub(super) static UNDECIDED_LIFECYCLE_AS_REFUSED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the runtime of its thread: the session
    /// change of a lifecycle command whose connection is closed is dropped
    /// by the coordinator, after the owner applied it.
    pub(super) static SUPPRESS_CLOSED_SESSION_CHANGE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// A defect a test plants in the coordinator
    /// of its thread (model `MReadyWork`, `mut-keep-flag-after-pop`): the
    /// pop of a work turn leaves the session's once-only flag set, so no
    /// later report queues another turn for it.
    pub(crate) static KEEP_WORK_FLAG_AFTER_POP: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The answer the runtime of this thread applies, under the planted defect.
#[cfg(test)]
pub(super) fn undecided_lifecycle_as_refused(reply: StoreReply) -> StoreReply {
    if UNDECIDED_LIFECYCLE_AS_REFUSED.with(std::cell::Cell::get)
        && reply == StoreReply::Outcome(StoreOutcome::PendingOrUnknown)
    {
        return StoreReply::Outcome(StoreOutcome::RejectedCertain(
            mqttiumd_contract::outcome::RejectReason::PreconditionFailed,
        ));
    }
    reply
}
