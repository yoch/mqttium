//! The messages that end once their time has passed, because no client may have
//! received them. Those of a busy broker are many: each question here reads
//! the ones that it is about, and no other.
use super::*;
use alloc::collections::BTreeSet;
use core::ops::Bound;

/// How such a message ends.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Lapse {
    /// It leaves memory: the store removes its own in its sweeps.
    Leaves { at: u64 },
    /// It is claimed: the store is asked to remove it.
    IsRemoved { at: u64 },
}

/// By their places in the table of the deliveries.
#[derive(Debug, Default)]
pub(super) struct Lapses {
    /// What the message clock last said, if it did.
    now: Option<u64>,
    /// Those whose time has not been seen to pass, by that time.
    ahead: BTreeSet<(u64, usize)>,
    /// Those to be removed, whose time has passed, by their session.
    owed: BTreeSet<(SessionId, usize)>,
}

impl Lapses {
    pub(super) fn enters(&mut self, index: usize, session: SessionId, lapse: Lapse) {
        match lapse {
            Lapse::IsRemoved { at } if Some(at) <= self.now => self.owed.insert((session, index)),
            Lapse::IsRemoved { at } | Lapse::Leaves { at } => self.ahead.insert((at, index)),
        };
    }

    pub(super) fn goes(&mut self, index: usize, session: SessionId, lapse: Lapse) {
        let (Lapse::IsRemoved { at } | Lapse::Leaves { at }) = lapse;
        if !self.ahead.remove(&(at, index)) {
            self.owed.remove(&(session, index));
        }
    }

    /// The message clock says `now`.
    pub(super) fn time_is(&mut self, now: MessageTime) {
        self.now = Some(now.logical);
    }

    /// Takes one whose time has passed.
    pub(super) fn take_passed(&mut self) -> Option<usize> {
        let &(at, _) = self.ahead.first()?;
        (Some(at) <= self.now)
            .then(|| self.ahead.pop_first())?
            .map(|(_, index)| index)
    }

    /// Those to be removed now: those of `session`, or all of them.
    pub(super) fn owed(&self, session: Option<SessionId>) -> impl Iterator<Item = usize> {
        let whole = (Bound::Unbounded, Bound::Unbounded);
        let range = session.map_or(whole, |session| {
            (
                Bound::Included((session, 0)),
                Bound::Included((session, usize::MAX)),
            )
        });
        self.owed.range(range).map(|&(_, index)| index)
    }

    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        self.ahead.clear();
        self.owed.clear();
    }
}
