//! Which connections a pass visits, and which of them first.
//!
//! A pass visits those that are ready, those that the last one left with work
//! (`Runtime::pending_peers`) and those with a deadline that is due: its cost
//! does not grow with the idle connections. It begins one place further than
//! the last one, or at the first connection that found no room in it.
//!
//! A crowd that ends at once is ready at once, and a pass that visited all of
//! it would keep the packet of every other client for as long. So a pass takes
//! a share of those that have ended, the oldest first, and all the others that
//! are ready.

use super::{ConnectionGeneration, Runtime};
use std::collections::VecDeque;
use std::time::Instant;

/// With fewer connections ready, a pass visits them all.
const CROWD: usize = 256;
/// The connections that have ended which a pass visits in a crowd.
const SHARE: usize = 64;

#[derive(Default)]
pub(super) struct Visits {
    /// The connections that have ended and wait for a later pass.
    pub(super) ended: Ended,
    /// The place of the next pass in the list of those that it visits.
    next: usize,
    /// The place of this pass.
    first: usize,
    /// The buffer of those that are ready, empty between two passes.
    ready: Vec<u64>,
    /// The buffer of the list that `Runtime::take_visits` lends.
    list: Vec<ConnectionGeneration>,
}

impl Visits {
    /// Whether the next pass visits connections that are not ready any more.
    #[inline]
    pub(super) fn are_left(&self) -> bool {
        !self.ended.is_empty()
    }

    /// The pass over `list`, that `Runtime::take_visits` gave, is over. The next
    /// one begins with `starved`, the place in it of the first connection that
    /// found no room.
    #[inline]
    pub(super) fn over(&mut self, list: Vec<ConnectionGeneration>, starved: Option<usize>) {
        if let Some(place) = starved {
            self.next = self.first.wrapping_add(place);
        }
        self.list = list;
    }

    /// The next pass begins with the oldest connection.
    #[cfg(test)]
    pub(super) fn begin_with_the_oldest(&mut self) {
        self.next = 0;
    }
}

impl Runtime<'_> {
    /// The connections that the pass at `now` visits, in their order, each
    /// once. `Visits::over` takes the list back.
    pub(super) fn take_visits(&mut self, now: Instant) -> Vec<ConnectionGeneration> {
        let visits = &mut self.visits;
        let mut list = std::mem::take(&mut visits.list);
        list.clear();
        self.ready_peers.drain_into(&mut visits.ready);
        let peers = &self.peers;
        (visits.ended).share(&mut visits.ready, self.stopping, |connection| {
            (peers.get(&ConnectionGeneration::new(connection)))
                .is_none_or(|peer| peer.io.client_left())
        });
        list.extend(self.pending_peers.iter().copied());
        list.extend(visits.ready.drain(..).map(ConnectionGeneration::new));
        #[cfg(test)]
        for (&generation, peer) in self.peers.iter() {
            if peer.io.uses_std_channel() {
                list.push(generation);
            }
        }
        self.peer_deadlines.take_due(
            now,
            &mut self.peers,
            self.started,
            self.progress_at,
            &mut list,
        );
        if list.len() > 1 {
            list.sort_unstable();
            list.dedup();
        }
        visits.first = 0;
        if !list.is_empty() {
            visits.first = visits.next % list.len();
            list.rotate_left(visits.first);
            visits.next = visits.first + 1;
        }
        list
    }
}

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
