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

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec::Vec;

    /// Each question answers as a look at every message does, whatever came,
    /// went and expired before it.
    #[test]
    fn the_answers_are_those_of_a_walk_of_all() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let (mut lapses, mut now) = (Lapses::default(), None);
        let mut all: Vec<Option<(SessionId, Lapse)>> = alloc::vec![None; 64];
        let (mut left, mut removed) = (0, 0);
        for _ in 0..50_000 {
            let index = below(64) as usize;
            if let Some((session, lapse)) = all[index].take() {
                lapses.goes(index, session, lapse);
            } else {
                let (session, at) = (SessionId::new(below(4)), below(40) + now.unwrap_or(0));
                let at = if below(8) == 0 { 0 } else { at };
                let lapse = match below(2) {
                    0 => Lapse::Leaves { at },
                    _ => Lapse::IsRemoved { at },
                };
                lapses.enters(index, session, lapse);
                all[index] = Some((session, lapse));
            }
            if below(4) == 0 {
                let time = now.unwrap_or(0) + below(10);
                now = Some(time);
                lapses.time_is(MessageTime { logical: time });
                while let Some(index) = lapses.take_passed() {
                    let (session, lapse) = all[index].expect("one that is held");
                    match lapse {
                        Lapse::IsRemoved { at } if at <= time => {
                            lapses.enters(index, session, lapse);
                        }
                        Lapse::Leaves { at } if at <= time => {
                            all[index] = None;
                            left += 1;
                        }
                        _ => panic!("{lapse:?} at {time}"),
                    }
                }
                let stays = |held: &Option<(SessionId, Lapse)>| !matches!(held, Some((_, Lapse::Leaves { at })) if *at <= time);
                assert!(all.iter().all(stays));
            }
            for session in [None, Some(SessionId::new(below(4)))] {
                let owed = |held: &Option<(SessionId, Lapse)>| match held {
                    Some((of, Lapse::IsRemoved { at })) => {
                        session.is_none_or(|session| session == *of) && Some(*at) <= now
                    }
                    _ => false,
                };
                let expected: Vec<_> = (0..64).filter(|&index| owed(&all[index])).collect();
                let mut found: Vec<_> = lapses.owed(session).collect();
                found.sort_unstable();
                assert_eq!(found, expected);
                removed += found.len();
            }
        }
        assert!(
            left > 1_000 && removed > 10_000,
            "{left} left, {removed} owed"
        );
    }
}
