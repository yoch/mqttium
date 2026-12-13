//! A lane of the core's inputs that knows how many of its inputs a pass
//! may still try (`Runtime::after_pass`).
//!
//! An input goes back to its lane in one of two ways. Refused (the core
//! handed it back for want of a resource, or an older input of its
//! connection must go first), it waits for a release: `refuse_back`
//! counts it. Queued anew (`push_back`), it may be taken at once, and so may the inputs
//! refused before it: whatever queued it may have released them, and a
//! pass that tries them all again ends in the same count. A productive
//! pass forgets every refusal (`forget_refusals`).
//!
//! The ACK and ordinary lanes are `Ordered` instead: a refused input is
//! parked in place, at its head (or aside when nothing orders it), with
//! what it waits for (`Park`), and costs no selection until a release
//! (`Releases`) makes it eligible.
//!
//! The lane is FIFO: an input popped from the front and refused goes to
//! the back, behind the ones not tried yet, so `refused` attempts since the
//! last forgetting have tried every input of the lane once `refused`
//! reaches its length. The refused inputs are the last `refused` of the
//! lane (an input refused at the head holds every input behind it, which
//! are then all refused): a removal lowers the count exactly when it takes
//! one of them, so an untried input is never hidden by the removal of a
//! refused one, and an input removed is never counted again.

use super::{Failure, Input};
use mqttiumd_contract::capacity::CapacityNeed;
use mqttiumd_contract::ids::ConnectionGeneration;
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

    /// An input refused by an attempt waits at the back for a release.
    #[inline]
    pub(super) fn refuse_back(&mut self, input: Input) {
        self.queue.push_back(input);
        self.refused = (self.refused + 1).min(self.queue.len());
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

/// An input the core refused for a resource, and what makes it worth
/// trying again (`Runtime::released`): the release counters and the free
/// outbox slots, as they were at the refusal. The wait is registered by
/// the refusal itself, before the dispatch that follows it can release
/// the resource.
#[derive(Clone, Copy, Debug)]
pub(super) struct Park {
    pub(super) need: CapacityNeed,
    pub(super) seen: Releases,
    pub(super) free: usize,
}

/// Releases of the resources an input may be parked for, counted: a
/// release adds one, and a park taken before it sees the counter past the
/// value it saw. No waiter is visited.
#[derive(Default, Debug, Clone, Copy)]
pub(super) struct Releases {
    /// A receipt collection applied (or a recovery): the receipt window.
    pub(super) receipts: u64,
    /// Any applied step: the results, lifecycle and session predicates.
    pub(super) results: u64,
    /// A step that ended an exchange or returned a credit, or payload
    /// bytes evicted.
    pub(super) resources: u64,
    /// A dispatch that handed effects on: slots of the effect box.
    pub(super) effects: u64,
    /// What made the last release, for the reports of tests.
    #[cfg(test)]
    pub(super) last: &'static str,
}

/// A release counter exhausted (`Releases::bump`): the run stops (cold).
#[cold]
#[inline(never)]
fn release_counter_exhausted() -> Failure {
    Failure::plain("release_counter_exhausted")
}

impl Releases {
    #[inline]
    pub(super) fn receipt(&mut self, site: &'static str) -> Result<(), Failure> {
        Self::bump(&mut self.receipts)?;
        self.note(site);
        Ok(())
    }

    #[inline]
    pub(super) fn result(&mut self, site: &'static str) -> Result<(), Failure> {
        Self::bump(&mut self.results)?;
        self.note(site);
        Ok(())
    }

    #[inline]
    pub(super) fn resource(&mut self, site: &'static str) -> Result<(), Failure> {
        Self::bump(&mut self.resources)?;
        self.note(site);
        Ok(())
    }

    #[inline]
    pub(super) fn effect(&mut self, site: &'static str) -> Result<(), Failure> {
        Self::bump(&mut self.effects)?;
        self.note(site);
        Ok(())
    }

    /// One more release. A park compares counters with `>`: a counter
    /// that wrapped would hide every later release from the inputs parked
    /// before it, so its exhaustion ends the run instead.
    #[inline]
    fn bump(counter: &mut u64) -> Result<(), Failure> {
        match counter.checked_add(1) {
            Some(next) => {
                *counter = next;
                Ok(())
            }
            None => Err(release_counter_exhausted()),
        }
    }

    #[inline]
    #[allow(clippy::unused_self)]
    fn note(&mut self, site: &'static str) {
        #[cfg(test)]
        {
            self.last = site;
        }
        let _ = site;
    }
}

/// Whether `input` opens a session.
#[inline]
pub(super) fn is_open(input: &Input) -> bool {
    open_connection(input).is_some()
}

/// The connection a session open is for.
#[inline]
pub(super) fn open_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::OpenSession { connection, .. }
        | Input::OpenSessionAt { connection, .. }
        | Input::OpenSessionWillAt { connection, .. } => Some(*connection),
        _ => None,
    }
}

/// A lane whose refused input is parked in place: its head waits for a
/// release, and the inputs behind it wait for it without being tried.
/// Inputs pushed at the front go ahead of a parked head, as they went
/// ahead of a refused one. Refused inputs with no order among them wait
/// aside (`park_aside`). Each input has one owner and one place for its
/// whole life.
#[derive(Default)]
pub(super) struct Ordered {
    queue: VecDeque<Input>,
    parked: Option<(usize, Park)>,
    aside: Vec<(Input, Park)>,
    /// The answers of the writer's business lane the lane holds, queued,
    /// parked or aside (`is_reply`).
    replies: usize,
    /// Arrival lookups and inputs moved by the release of opens and their
    /// placement: what a test bounds.
    #[cfg(test)]
    work: u64,
}

/// An answer of the writer's business lane: a result of the store or the
/// page of a Will read, whose room in the writer's reply storage it holds
/// until its disposition (`Runtime::reply_room`).
#[inline(always)]
fn is_reply(input: &Input) -> bool {
    matches!(input, Input::StoreResult { .. } | Input::WillPage { .. })
}

impl Ordered {
    #[inline]
    pub(super) fn push_back(&mut self, input: Input) {
        self.replies += usize::from(is_reply(&input));
        self.queue.push_back(input);
    }

    /// An input ahead of everything, a parked head included.
    #[inline]
    pub(super) fn push_front(&mut self, input: Input) {
        self.replies += usize::from(is_reply(&input));
        self.queue.push_front(input);
        if let Some((index, _)) = self.parked.as_mut() {
            *index += 1;
        }
    }

    pub(super) fn extend(&mut self, inputs: impl IntoIterator<Item = Input>) {
        for input in inputs {
            self.push_back(input);
        }
    }

    /// The answers of the writer's business lane held, queued, parked or
    /// aside: a counter, no walk.
    #[inline]
    pub(super) fn replies(&self) -> usize {
        self.replies
    }

    /// The parked head, when it is the next input of the lane.
    #[inline]
    pub(super) fn parked_front(&self) -> Option<&Park> {
        match &self.parked {
            Some((0, park)) => Some(park),
            _ => None,
        }
    }

    /// The parked head and its place, if any.
    #[inline]
    pub(super) fn parked(&self) -> Option<&(usize, Park)> {
        self.parked.as_ref()
    }

    /// The next input. The caller checked that it is not a parked head
    /// waiting for its release (`parked_front`); a parked head taken here
    /// is no longer parked.
    #[inline]
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        let input = self.queue.pop_front()?;
        self.replies -= usize::from(is_reply(&input));
        match self.parked.as_mut() {
            Some((0, _)) => self.parked = None,
            Some((index, _)) => *index -= 1,
            None => {}
        }
        Some(input)
    }

    /// The input just taken from the front waits there for `park`; what
    /// is behind it waits for it.
    pub(super) fn park_front(&mut self, input: Input, park: Park) {
        self.replies += usize::from(is_reply(&input));
        self.queue.push_front(input);
        self.parked = Some((0, park));
    }

    /// A refused input with no order among the others waits aside.
    pub(super) fn park_aside(&mut self, input: Input, park: Park) {
        self.replies += usize::from(is_reply(&input));
        self.aside.push((input, park));
    }

    /// The inputs waiting aside.
    pub(super) fn aside(&self) -> &[(Input, Park)] {
        &self.aside
    }

    /// Takes the inputs aside that `released` says may go back to the
    /// lane, at its back. Called only while some wait. The session opens
    /// released are handed to `opens` instead, for their place by arrival
    /// (`insert_opens`); every other input released goes to the back in
    /// the order of the swap removal, as before. A release of the opens
    /// alone (`release_aside_opens`) may have left the others in another
    /// order aside than a whole release would have: they carry none.
    /// How many went back, those opens included.
    #[cold]
    pub(super) fn release_aside(
        &mut self,
        mut released: impl FnMut(&Park) -> bool,
        opens: &mut Vec<Input>,
    ) -> usize {
        let mut index = 0;
        let mut back = 0;
        while index < self.aside.len() {
            if released(&self.aside[index].1) {
                let (input, _) = self.aside.swap_remove(index);
                if is_open(&input) {
                    opens.push(input);
                } else {
                    self.queue.push_back(input);
                }
                back += 1;
            } else {
                index += 1;
            }
        }
        back
    }

    /// Hands to `opens`, in their order aside, the session opens aside that
    /// `released` says may go back; the other inputs aside stay where they
    /// are, in their order. One stable pass over the inputs aside. How
    /// many were handed.
    #[cold]
    pub(super) fn release_aside_opens(
        &mut self,
        mut released: impl FnMut(&Park) -> bool,
        opens: &mut Vec<Input>,
    ) -> usize {
        let before = opens.len();
        #[cfg(test)]
        {
            self.work += self.aside.len() as u64;
        }
        opens.extend(
            self.aside
                .extract_if(.., |(input, park)| is_open(input) && released(park))
                .map(|(input, _)| input),
        );
        opens.len() - before
    }

    /// Puts the opens released from aside back in the lane by their
    /// arrival, `order` (the number of their CONNECT, `None` for one whose
    /// request is gone): each goes ahead of the first queued open that
    /// arrived after it, never ahead of a parked head or of what precedes
    /// it; an open with no later one queued, or no number, goes to the
    /// back. One sort of the opens released, then one merge with the
    /// queue: each input is looked up and moved once. Drains `opens`.
    #[cold]
    pub(super) fn insert_opens(
        &mut self,
        opens: &mut Vec<Input>,
        order: impl Fn(&Input) -> Option<u64>,
    ) {
        if opens.is_empty() {
            return;
        }
        let mut keyed: Vec<(u64, Input)> = opens
            .drain(..)
            .map(|input| (order(&input).unwrap_or(u64::MAX), input))
            .collect();
        // Stable: opens of one number keep their order.
        keyed.sort_by_key(|(number, _)| *number);
        let first = self.parked.as_ref().map_or(0, |(at, _)| at + 1);
        #[cfg(test)]
        {
            let queued = self.queue.len() as u64;
            let released = keyed.len() as u64;
            self.work += released + queued.saturating_sub(first as u64) + queued + released;
        }
        let capacity = self.queue.len() + keyed.len();
        let queued = std::mem::replace(&mut self.queue, VecDeque::with_capacity(capacity));
        let mut released = keyed.into_iter().peekable();
        for (index, input) in queued.into_iter().enumerate() {
            if index >= first
                && let Some(later) = order(&input)
            {
                while let Some((_, open)) = released.next_if(|(number, _)| *number < later) {
                    self.queue.push_back(open);
                }
            }
            self.queue.push_back(input);
        }
        self.queue.extend(released.map(|(_, open)| open));
    }

    /// The inputs queued, parked and aside included.
    #[inline]
    pub(super) fn total(&self) -> usize {
        self.queue.len() + self.aside.len()
    }

    /// Every input, the queued ones in order, then those aside.
    pub(super) fn all(&self) -> impl Iterator<Item = &Input> {
        self.queue
            .iter()
            .chain(self.aside.iter().map(|(input, _)| input))
    }

    /// Keeps the inputs `keep` accepts, the queued and those aside; a
    /// parked head removed parks nothing any more.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&Input) -> bool) {
        if let Some((at, park)) = self.parked {
            let mut index = 0;
            let mut before = 0;
            let mut head_kept = false;
            self.queue.retain(|input| {
                let kept = keep(input);
                if kept && index < at {
                    before += 1;
                }
                if index == at {
                    head_kept = kept;
                }
                index += 1;
                kept
            });
            self.parked = head_kept.then_some((before, park));
        } else {
            self.queue.retain(|input| keep(input));
        }
        self.aside.retain(|(input, _)| keep(input));
        self.recount();
    }

    /// Every input, out of the lane, parks forgotten.
    pub(super) fn clear(&mut self) {
        self.queue.clear();
        self.parked = None;
        self.aside.clear();
        self.replies = 0;
    }

    /// The answers counted again after a removal by predicate.
    fn recount(&mut self) {
        self.replies = self.all().filter(|input| is_reply(input)).count();
    }

    /// Every queued input, out of the lane, in order. Tests.
    #[cfg(test)]
    pub(super) fn drain(
        &mut self,
        all: std::ops::RangeFull,
    ) -> std::collections::vec_deque::Drain<'_, Input> {
        self.parked = None;
        self.replies = self
            .aside
            .iter()
            .filter(|(input, _)| is_reply(input))
            .count();
        self.queue.drain(all)
    }

    /// The queued input at `index`, out of the lane. Tests.
    #[cfg(test)]
    pub(super) fn remove(&mut self, index: usize) -> Option<Input> {
        let input = self.queue.remove(index)?;
        self.replies -= usize::from(is_reply(&input));
        match self.parked {
            Some((at, _)) if at == index => self.parked = None,
            Some((ref mut at, _)) if *at > index => *at -= 1,
            _ => {}
        }
        Some(input)
    }
}

/// The queued inputs, a parked head included, those aside not.
impl Deref for Ordered {
    type Target = VecDeque<Input>;

    #[inline]
    fn deref(&self) -> &VecDeque<Input> {
        &self.queue
    }
}

impl<'a> IntoIterator for &'a Ordered {
    type Item = &'a Input;
    type IntoIter = std::collections::vec_deque::Iter<'a, Input>;

    fn into_iter(self) -> Self::IntoIter {
        self.queue.iter()
    }
}

/// Every input, the queued ones in order, then those aside.
impl IntoIterator for Ordered {
    type Item = Input;
    type IntoIter = std::iter::Chain<
        std::collections::vec_deque::IntoIter<Input>,
        std::iter::Map<std::vec::IntoIter<(Input, Park)>, fn((Input, Park)) -> Input>,
    >;

    fn into_iter(self) -> Self::IntoIter {
        let aside: fn((Input, Park)) -> Input = |(input, _)| input;
        self.queue
            .into_iter()
            .chain(self.aside.into_iter().map(aside))
    }
}

/// New inputs, none parked.
impl From<VecDeque<Input>> for Ordered {
    fn from(queue: VecDeque<Input>) -> Self {
        let replies = queue.iter().filter(|input| is_reply(input)).count();
        Self {
            queue,
            parked: None,
            aside: Vec::new(),
            replies,
            #[cfg(test)]
            work: 0,
        }
    }
}

impl std::fmt::Debug for Ordered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.parked.is_none() && self.aside.is_empty() {
            return self.queue.fmt(f);
        }
        f.debug_struct("Ordered")
            .field("queue", &self.queue)
            .field("parked", &self.parked)
            .field("aside", &self.aside)
            .finish()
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

    fn park() -> Park {
        Park {
            need: CapacityNeed {
                resource: mqttiumd_contract::capacity::Resource::ReceiptSlots,
                amount: 1,
                wake: mqttiumd_contract::capacity::WakeCondition::ResultDelivered,
            },
            seen: Releases::default(),
            free: 0,
        }
    }

    /// A parked head stays the head of what is behind it: front pushes go
    /// ahead of it, removals around it keep its place, and its removal
    /// parks nothing.
    #[test]
    fn an_ordered_lane_keeps_its_parked_head_in_place() {
        let mut lane = Ordered::default();
        lane.push_back(input(2));
        let head = lane.pop_front().unwrap();
        lane.park_front(head, park());
        lane.push_back(input(3));
        assert!(lane.parked_front().is_some());
        lane.push_front(input(1));
        assert_eq!(lane.parked().map(|(at, _)| *at), Some(1));
        assert!(lane.parked_front().is_none(), "the front push goes ahead");
        assert_eq!(lane.pop_front(), Some(input(1)));
        assert_eq!(lane.parked().map(|(at, _)| *at), Some(0));
        lane.push_front(input(0));
        lane.retain(|queued| *queued != input(0));
        assert_eq!(lane.parked().map(|(at, _)| *at), Some(0));
        lane.retain(|queued| *queued != input(2));
        assert!(lane.parked().is_none(), "the removed head parks nothing");
        assert_eq!(lane.pop_front(), Some(input(3)));
        lane.park_aside(input(4), park());
        assert_eq!((lane.len(), lane.total()), (0, 1));
        let mut opens = Vec::new();
        assert_eq!(lane.release_aside(|_| true, &mut opens), 1);
        assert!(opens.is_empty());
        assert_eq!((lane.len(), lane.aside().len()), (1, 0));
    }

    fn open(n: u64) -> Input {
        Input::OpenSession {
            connection: ConnectionGeneration::new(n),
            client_id: mqttiumd_contract::packet::SharedBytes::copy_from(b"c", 23).unwrap(),
            clean_start: false,
            expiry: mqttiumd_contract::session::SessionExpiry::Never,
        }
    }

    /// The release of the opens aside takes the opens whose release came,
    /// in their order aside, and leaves every other input aside in its
    /// order: nothing lost, nothing taken twice.
    #[test]
    fn releasing_the_opens_aside_leaves_the_other_inputs_in_place() {
        let mut lane = Ordered::default();
        lane.park_aside(input(1), park());
        lane.park_aside(open(2), park());
        lane.park_aside(input(3), park());
        lane.park_aside(open(4), park());
        lane.park_aside(open(5), park());
        let mut tried = 0;
        let mut opens = Vec::new();
        assert_eq!(
            lane.release_aside_opens(
                |_| {
                    tried += 1;
                    tried != 3
                },
                &mut opens
            ),
            2
        );
        assert_eq!(tried, 3, "each open aside is asked once");
        assert!(opens.iter().eq([open(2), open(4)].iter()));
        let expected = [input(1), input(3), open(5)];
        assert!(lane.aside().iter().map(|(i, _)| i).eq(expected.iter()));
        let mut none = Vec::new();
        assert_eq!(lane.release_aside_opens(|_| false, &mut none), 0);
        assert_eq!(lane.total(), 3);
    }

    /// Within one whole release, the opens are handed over and every other
    /// input released goes to the back in the order the swap removal gave
    /// them before; the same are left aside.
    #[test]
    fn a_whole_release_puts_the_other_inputs_back_in_the_order_of_its_swap_removal() {
        // Each park names its input (`free`), so that the release can
        // choose: 1, 2, 5 and 6 are released, 3 and 4 kept.
        let named = |n: usize| Park { free: n, ..park() };
        let mut lane = Ordered::default();
        for n in 1..=6u64 {
            let entry = if n % 2 == 0 { open(n) } else { input(n) };
            lane.park_aside(entry, named(n as usize));
        }
        let mut opens = Vec::new();
        let back = lane.release_aside(|p| [1, 2, 5, 6].contains(&p.free), &mut opens);
        assert_eq!(back, 4);
        let mut queued = Vec::new();
        while let Some(input) = lane.pop_front() {
            queued.push(input);
        }
        // Visits: 1 taken (6 moves to its place), 6 taken (5 moves), 5
        // taken (4 moves), 4 kept, 2 taken (3 moves), 3 kept: before, the
        // opens went to the back between them, 1, 6, 5, 2.
        assert!(queued.iter().eq([input(1), input(5)].iter()));
        assert!(opens.iter().eq([open(6), open(2)].iter()));
        assert!(
            lane.aside()
                .iter()
                .map(|(i, _)| i)
                .eq([open(4), input(3)].iter())
        );
    }

    /// Opens released go back by the number of their CONNECT: ahead of
    /// the first queued open that arrived after them, behind everything
    /// else ahead of it, never ahead of a parked head; one without a
    /// number goes to the back.
    #[test]
    fn released_opens_go_back_in_arrival_order() {
        let order = |input: &Input| open_connection(input).map(|c| c.get() * 10);
        let mut lane = Ordered::default();
        lane.push_back(input(100));
        let head = lane.pop_front().unwrap();
        lane.park_front(head, park());
        lane.push_back(open(3));
        lane.push_back(input(101));
        lane.push_back(open(7));
        let mut opens = vec![open(8), open(1), open(5)];
        lane.insert_opens(&mut opens, order);
        assert!(opens.is_empty());
        assert_eq!(lane.parked().map(|(at, _)| *at), Some(0));
        let mut queued = Vec::new();
        while lane.parked_front().is_none()
            && let Some(input) = lane.pop_front()
        {
            queued.push(input);
        }
        assert!(queued.is_empty(), "the parked head stays first");
        let mut lane2 = Ordered::default();
        lane2.push_back(open(3));
        lane2.push_back(input(101));
        lane2.push_back(open(7));
        let mut opens = vec![open(8), open(1), open(5)];
        lane2.insert_opens(&mut opens, |input| {
            open_connection(input).and_then(|c| (c.get() != 8).then(|| c.get() * 10))
        });
        let mut queued = Vec::new();
        while let Some(input) = lane2.pop_front() {
            queued.push(input);
        }
        assert!(
            queued
                .iter()
                .eq([open(1), open(3), input(101), open(5), open(7), open(8)].iter())
        );
    }

    /// A wave of opens released by one answer goes back in work linear in
    /// the inputs aside and queued: 4 096 opens aside, behind a lifecycle
    /// that held them, beside a queue of 3 000 inputs whose opens arrived
    /// between them. Counted: arrival lookups and inputs moved, in test
    /// builds; a removal per open and an insertion scan per open took
    /// 27 584 998 of them here.
    #[test]
    fn a_wave_of_released_opens_goes_back_in_linear_work() {
        const ASIDE: u64 = 4_096;
        const QUEUED: u64 = 3_000;
        let mut lane = Ordered::default();
        for n in 0..QUEUED {
            lane.push_back(if n % 2 == 0 {
                open(2 * n + 1)
            } else {
                input(1_000_000 + n)
            });
        }
        for n in 0..ASIDE {
            lane.park_aside(open(2 * n + 2), park());
        }
        let order = |input: &Input| open_connection(input).map(|c| c.get());
        let mut opens = Vec::new();
        assert_eq!(
            lane.release_aside_opens(|_| true, &mut opens),
            ASIDE as usize
        );
        lane.insert_opens(&mut opens, order);
        let work = lane.work;
        let mut last = 0;
        let mut count = 0;
        while let Some(queued) = lane.pop_front() {
            count += 1;
            if let Some(number) = order(&queued) {
                assert!(number > last, "open {number} after {last}");
                last = number;
            }
        }
        assert_eq!(count, ASIDE + QUEUED);
        assert!(
            work <= 4 * (ASIDE + QUEUED),
            "{work} lookups and moves for {} inputs",
            ASIDE + QUEUED
        );
    }

    /// A release of the opens alone, then a whole release: of aside
    /// [open, A, B], one whole release gives the others as [B, A] (the
    /// swap removal moves B into the open's place); the opens first, then
    /// the rest, gives [A, B]. These inputs carry no order among them:
    /// both are acceptable, and this pins the two-stage one.
    #[test]
    fn a_release_of_the_opens_then_a_whole_release_keeps_the_others_in_their_order_aside() {
        let mut whole = Ordered::default();
        whole.park_aside(open(1), park());
        whole.park_aside(input(2), park());
        whole.park_aside(input(3), park());
        let mut opens = Vec::new();
        assert_eq!(whole.release_aside(|_| true, &mut opens), 3);
        assert!(opens.iter().eq([open(1)].iter()));
        assert_eq!(whole.pop_front(), Some(input(3)));
        assert_eq!(whole.pop_front(), Some(input(2)));

        let mut staged = Ordered::default();
        staged.park_aside(open(1), park());
        staged.park_aside(input(2), park());
        staged.park_aside(input(3), park());
        let mut opens = Vec::new();
        assert_eq!(staged.release_aside_opens(|_| true, &mut opens), 1);
        assert!(opens.iter().eq([open(1)].iter()));
        let mut none = Vec::new();
        assert_eq!(staged.release_aside(|_| true, &mut none), 2);
        assert!(none.is_empty());
        assert_eq!(staged.pop_front(), Some(input(2)));
        assert_eq!(staged.pop_front(), Some(input(3)));
        assert_eq!(staged.total(), 0);
    }
}
