//! A lane of the core's inputs that knows how many of its inputs a pass
//! may still try (`Runtime::after_pass`).
//!
//! An input goes back to its lane in one of two ways. Refused (the core
//! handed it back for want of a resource, or an older input of its
//! connection must go first), it waits for a release: `refuse_back`,
//! `refuse_front` and `refuse_all` count it. Queued anew (`push_back`,
//! `push_front`, `extend`), it may be taken at once, and so may the inputs
//! refused before it: whatever queued it may have released them, and a
//! pass that tries them all again ends in the same count. A productive
//! pass forgets every refusal (`forget_refusals`).
//!
//! The lane is FIFO: an input popped from the front and refused goes to
//! the back, behind the ones not tried yet, so `refused` attempts since the
//! last forgetting have tried every input of the lane once `refused`
//! reaches its length. The refused inputs are the last `refused` of the
//! lane (an input refused at the head holds every input behind it, which
//! are then all refused): a removal lowers the count exactly when it takes
//! one of them, so an untried input is never hidden by the removal of a
//! refused one, and an input removed is never counted again.

use super::Input;
use std::collections::VecDeque;
use std::ops::Deref;

#[derive(Default)]
pub(super) struct Lane {
    queue: VecDeque<Input>,
    refused: usize,
}

impl Lane {
    /// A new input: the lane's inputs may all be tried again.
    #[inline]
    pub(super) fn push_back(&mut self, input: Input) {
        self.queue.push_back(input);
        self.refused = 0;
    }

    /// A new input at the head: as `push_back`.
    #[inline]
    pub(super) fn push_front(&mut self, input: Input) {
        self.queue.push_front(input);
        self.refused = 0;
    }

    /// New inputs: as `push_back`.
    pub(super) fn extend(&mut self, inputs: impl IntoIterator<Item = Input>) {
        self.queue.extend(inputs);
        self.refused = 0;
    }

    /// An input refused by an attempt waits at the back for a release.
    #[inline]
    pub(super) fn refuse_back(&mut self, input: Input) {
        self.queue.push_back(input);
        self.refused = (self.refused + 1).min(self.queue.len());
    }

    /// An input refused by an attempt keeps its place at the head, and
    /// every input behind it waits for it.
    #[inline]
    pub(super) fn refuse_front(&mut self, input: Input) {
        self.queue.push_front(input);
        self.refused = self.queue.len();
    }

    /// Every input of the lane waits behind its refused head.
    #[inline]
    pub(super) fn refuse_all(&mut self) {
        self.refused = self.queue.len();
    }

    /// The inputs no attempt refused since the last release.
    #[inline]
    pub(super) fn untried(&self) -> usize {
        self.queue.len().saturating_sub(self.refused)
    }

    /// A release: every input may be tried again.
    #[inline]
    pub(super) fn forget_refusals(&mut self) {
        self.refused = 0;
    }

    /// Whether the input at `index` is one of the refused ones.
    #[inline]
    fn is_refused(&self, index: usize) -> bool {
        index < self.queue.len() && index >= self.queue.len() - self.refused.min(self.queue.len())
    }

    /// The head, out of the lane.
    #[inline]
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        if self.is_refused(0) {
            self.refused -= 1;
        }
        self.queue.pop_front()
    }

    /// The input at `index`, out of the lane. Tests.
    #[cfg(test)]
    pub(super) fn remove(&mut self, index: usize) -> Option<Input> {
        if self.is_refused(index) {
            self.refused -= 1;
        }
        self.queue.remove(index)
    }

    /// Keeps the inputs `keep` accepts, the refused ones still counted.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&Input) -> bool) {
        let first_refused = self.queue.len() - self.refused.min(self.queue.len());
        let mut index = 0;
        let mut refused = 0;
        self.queue.retain(|input| {
            let kept = keep(input);
            if kept && index >= first_refused {
                refused += 1;
            }
            index += 1;
            kept
        });
        self.refused = refused;
    }

    /// Every input, out of the lane, in order. Tests.
    #[cfg(test)]
    pub(super) fn drain(
        &mut self,
        all: std::ops::RangeFull,
    ) -> std::collections::vec_deque::Drain<'_, Input> {
        self.refused = 0;
        self.queue.drain(all)
    }

    /// Every input, out of the lane.
    pub(super) fn clear(&mut self) {
        self.queue.clear();
        self.refused = 0;
    }

    /// The refusals counted. Tests.
    #[cfg(test)]
    pub(super) fn refused(&self) -> usize {
        self.refused.min(self.queue.len())
    }
}

impl Deref for Lane {
    type Target = VecDeque<Input>;

    #[inline]
    fn deref(&self) -> &VecDeque<Input> {
        &self.queue
    }
}

impl<'a> IntoIterator for &'a Lane {
    type Item = &'a Input;
    type IntoIter = std::collections::vec_deque::Iter<'a, Input>;

    fn into_iter(self) -> Self::IntoIter {
        self.queue.iter()
    }
}

impl IntoIterator for Lane {
    type Item = Input;
    type IntoIter = std::collections::vec_deque::IntoIter<Input>;

    fn into_iter(self) -> Self::IntoIter {
        self.queue.into_iter()
    }
}

/// New inputs, none refused.
impl From<VecDeque<Input>> for Lane {
    fn from(queue: VecDeque<Input>) -> Self {
        Self { queue, refused: 0 }
    }
}

impl std::fmt::Debug for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.queue.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mqttiumd_contract::ids::ConnectionGeneration;

    fn input(n: u64) -> Input {
        Input::ConnectionClosed {
            connection: ConnectionGeneration::new(n),
        }
    }

    /// Two refusals of the same input count once; an input queued after
    /// them makes the lane runnable again, and a whole round of refusals
    /// over a rotating lane counts every input.
    #[test]
    fn a_lane_counts_each_refused_input_once_and_a_new_one_releases_it() {
        let mut lane = Lane::default();
        lane.push_back(input(1));
        assert_eq!(lane.untried(), 1);
        let first = lane.pop_front().unwrap();
        lane.refuse_back(first);
        assert_eq!(lane.untried(), 0);
        let again = lane.pop_front().unwrap();
        lane.refuse_back(again);
        assert_eq!((lane.untried(), lane.refused()), (0, 1));
        lane.push_back(input(2));
        assert_eq!(lane.untried(), 2, "a new input releases the lane");
        for _ in 0..2 {
            let tried = lane.pop_front().unwrap();
            lane.refuse_back(tried);
        }
        assert_eq!(lane.untried(), 0);
        lane.push_back(input(3));
        assert_eq!(lane.untried(), 3);
        lane.refuse_all();
        assert_eq!(lane.untried(), 0);
        lane.forget_refusals();
        assert_eq!(lane.untried(), 3);
    }

    /// Removing a refused input does not hide an untried one: of
    /// `[untried A, refused B]`, removing B leaves A untried, whether by
    /// position or by a predicate; removing A leaves B refused.
    #[test]
    fn removing_a_refused_input_leaves_the_untried_ones_untried() {
        let mut lane = Lane::default();
        lane.push_back(input(1));
        lane.refuse_back(input(2));
        assert_eq!((lane.untried(), lane.refused()), (1, 1));
        let removed = lane.remove(1);
        assert_eq!(removed, Some(input(2)));
        assert_eq!(lane.untried(), 1, "removing B hid A");

        let mut lane = Lane::default();
        lane.push_back(input(1));
        lane.refuse_back(input(2));
        lane.retain(|queued| *queued != input(2));
        assert_eq!(lane.untried(), 1, "retaining A hid it");

        let mut lane = Lane::default();
        lane.push_back(input(1));
        lane.refuse_back(input(2));
        lane.retain(|queued| *queued != input(1));
        assert_eq!(
            (lane.untried(), lane.refused()),
            (0, 1),
            "B is still refused"
        );
    }
}
