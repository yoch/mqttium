//! Counts of the work some transitions do, kept by test builds only.
//!
//! A witness reads them to show that the cost of one event does not grow
//! with unrelated state. Outside tests `note` compiles to nothing and no
//! count exists: no transition reads one, so none decides anything.

/// A unit of work a witness counts.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Work {
    /// A slot examined because a connection closed.
    ClosedSlot,
}

#[cfg(test)]
std::thread_local! {
    static COUNTS: core::cell::Cell<[usize; 1]> = const { core::cell::Cell::new([0; 1]) };
}

#[cfg(test)]
const fn slot(work: Work) -> usize {
    match work {
        Work::ClosedSlot => 0,
    }
}

/// Adds `amount` units of `work` to the count of this thread.
#[inline]
pub(crate) fn note(work: Work, amount: usize) {
    #[cfg(test)]
    COUNTS.with(|counts| {
        let mut now = counts.get();
        now[slot(work)] = now[slot(work)].saturating_add(amount);
        counts.set(now);
    });
    #[cfg(not(test))]
    let _ = (work, amount);
}

/// The units of `work` this thread counted since the last call, which
/// starts the count again.
#[cfg(test)]
pub(crate) fn take(work: Work) -> usize {
    COUNTS.with(|counts| {
        let mut now = counts.get();
        let seen = now[slot(work)];
        now[slot(work)] = 0;
        counts.set(now);
        seen
    })
}
