//! The tasks of a reactor that are ready to run, the oldest first, in two
//! lines: those whose client has gone, and the others. While both have one,
//! each gives one in turn. So a crowd of clients lost at once does not stand
//! before those that stay, nor before what these are sent, and is served all
//! the same however busy they are.

use std::collections::VecDeque;

/// A slot and its epoch.
type Task = (usize, u64);

#[derive(Default)]
pub(super) struct ReadyLine {
    others: VecDeque<Task>,
    gone: VecDeque<Task>,
    /// The last task given was not of a client gone: one of these is next.
    gone_next: bool,
}

impl ReadyLine {
    pub(super) fn push_back(&mut self, task: Task) {
        self.others.push_back(task);
    }

    /// A task whose client has closed its side, or whose connection failed.
    pub(super) fn push_gone(&mut self, task: Task) {
        self.gone.push_back(task);
    }

    fn gives_gone(&self) -> bool {
        self.others.is_empty() || (self.gone_next && !self.gone.is_empty())
    }

    /// The task that `pop_front` gives.
    pub(super) fn front(&self) -> Option<&Task> {
        if self.gives_gone() {
            self.gone.front()
        } else {
            self.others.front()
        }
    }

    pub(super) fn pop_front(&mut self) -> Option<Task> {
        let gone = self.gives_gone();
        self.gone_next = !gone;
        if gone {
            self.gone.pop_front()
        } else {
            self.others.pop_front()
        }
    }

    /// Takes back the task that `pop_front` has just given: it is next again.
    pub(super) fn push_front(&mut self, task: Task) {
        let gone = !self.gone_next;
        self.gone_next = gone;
        if gone {
            self.gone.push_front(task);
        } else {
            self.others.push_front(task);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.others.is_empty() && self.gone.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.others.clear();
        self.gone.clear();
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&Task) -> bool) {
        self.others.retain(&mut keep);
        self.gone.retain(keep);
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Task> {
        self.others.iter().chain(&self.gone)
    }

    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = &mut Task> {
        self.others.iter_mut().chain(&mut self.gone)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slots(line: &mut ReadyLine) -> Vec<usize> {
        std::iter::from_fn(|| line.pop_front().map(|(slot, _)| slot)).collect()
    }

    #[test]
    fn a_crowd_that_is_gone_stands_before_nobody() {
        let mut line = ReadyLine::default();
        (100..200).for_each(|slot| line.push_gone((slot, 1)));
        assert_eq!(line.pop_front(), Some((100, 1)));
        // They come after a hundred clients gone: they wait for one each.
        line.push_back((1, 1));
        line.push_back((2, 1));
        assert_eq!(slots(&mut line)[..5], [1, 101, 2, 102, 103]);
        assert!(line.is_empty());
    }

    #[test]
    fn those_gone_have_every_second_turn_of_a_busy_reactor() {
        let mut line = ReadyLine::default();
        (0..4).for_each(|slot| line.push_back((slot, 1)));
        (100..102).for_each(|slot| line.push_gone((slot, 1)));
        assert_eq!(slots(&mut line), [0, 100, 1, 101, 2, 3]);
    }

    #[test]
    fn a_task_taken_back_is_the_next_one() {
        for gone in [false, true] {
            let mut line = ReadyLine::default();
            line.push_back((1, 1));
            line.push_gone((100, 1));
            line.push_back((2, 1));
            line.push_gone((101, 1));
            if gone {
                assert_eq!(line.pop_front(), Some((1, 1)));
            }
            let given = line.pop_front().unwrap();
            line.push_front(given);
            assert_eq!(line.front(), Some(&given));
            let left = if gone {
                vec![100, 2, 101]
            } else {
                vec![1, 100, 2, 101]
            };
            assert_eq!(slots(&mut line), left);
        }
    }
}
