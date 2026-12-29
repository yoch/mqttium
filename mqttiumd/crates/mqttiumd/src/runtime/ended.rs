//! Which of the connections that are ready a pass visits. A crowd that ends
//! at once is ready at once, and a pass that visited all of it would keep the
//! packet of every other client for as long. So a pass takes a share of those
//! that have ended, the oldest first, and all the others that are ready.

use std::collections::VecDeque;

/// With fewer connections ready, a pass visits them all.
const CROWD: usize = 256;
/// The connections that have ended which a pass visits in a crowd.
const SHARE: usize = 64;

/// The connections that have ended and wait for a later pass.
pub(super) struct Ended {
    waiting: VecDeque<u64>,
    /// `CROWD` and `SHARE`, but in the tests of a few connections.
    pub(super) crowd: usize,
    pub(super) share: usize,
}

impl Default for Ended {
    fn default() -> Self {
        Self {
            waiting: VecDeque::new(),
            crowd: CROWD,
            share: SHARE,
        }
    }
}

impl Ended {
    /// Whether a pass has more to visit than what is `ready`.
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    /// Leaves in `ready` what this pass visits. `ended` says it of a
    /// connection, or that it is no longer there. With `all`, none waits.
    #[inline]
    pub(super) fn share(&mut self, ready: &mut Vec<u64>, all: bool, ended: impl Fn(u64) -> bool) {
        if ready.len() > self.crowd || !self.waiting.is_empty() {
            self.share_crowd(ready, all, ended);
        }
    }

    #[cold]
    fn share_crowd(&mut self, ready: &mut Vec<u64>, all: bool, ended: impl Fn(u64) -> bool) {
        ready.retain(|&connection| {
            let waits = ended(connection);
            if waits {
                self.waiting.push_back(connection);
            }
            !waits
        });
        let share = if all { usize::MAX } else { self.share };
        ready.extend(self.waiting.drain(..share.min(self.waiting.len())));
        if self.waiting.is_empty() {
            self.waiting = VecDeque::new();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_crowd_that_ends_goes_by_shares_and_the_others_at_once() {
        let mut ended = Ended::default();
        let gone = |connection| connection < 1_000;
        let mut ready: Vec<u64> = (0..1_000).chain([5_000]).collect();
        ended.share(&mut ready, false, gone);
        assert_eq!(ready.pop(), Some(63));
        assert!(ready.contains(&5_000) && ready.len() == SHARE);
        // Those that end now go behind, those that are busy at once.
        let mut seen = SHARE as u64;
        while !ended.is_empty() {
            let mut ready = vec![6_000];
            ended.share(&mut ready, false, gone);
            assert_eq!(ready.remove(0), 6_000);
            assert!(ready.len() <= SHARE);
            for connection in ready {
                assert_eq!(connection, seen, "the oldest first");
                seen += 1;
            }
        }
        assert_eq!(seen, 1_000);
    }

    #[test]
    fn fewer_go_all_together_and_so_does_a_crowd_at_the_stop() {
        let mut ended = Ended::default();
        let mut ready: Vec<u64> = (0..CROWD as u64).collect();
        ended.share(&mut ready, false, |_| true);
        assert!(ready.len() == CROWD && ended.is_empty());
        let mut ready: Vec<u64> = (0..1_000).collect();
        ended.share(&mut ready, false, |_| true);
        assert_eq!(ready.len(), SHARE);
        let mut ready = vec![7_000];
        ended.share(&mut ready, true, |_| true);
        assert!(ready.len() == 1_001 - SHARE && ended.is_empty());
    }
}
