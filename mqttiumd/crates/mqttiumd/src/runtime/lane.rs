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

use super::{Failure, Input, Runtime, closing_generation, note_end_visited};
use mqttiumd_contract::capacity::CapacityNeed;
use mqttiumd_contract::flat_map::SegmentedSet;
use mqttiumd_contract::ids::ConnectionGeneration;
use std::collections::{BTreeMap, VecDeque};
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

    /// Keeps the inputs `keep` accepts, the refused ones still counted. Tests.
    #[cfg(test)]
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

/// The lane of the transports' closes, at most one of a connection, which
/// says in one look-up whether that of a connection waits, however many
/// do.
pub(super) struct Closes {
    lane: Lane,
    of: SegmentedSet<ConnectionGeneration>,
}

impl Closes {
    pub(super) fn new(connections: usize) -> Self {
        Self {
            lane: Lane::default(),
            of: SegmentedSet::with_limit(connections),
        }
    }

    /// Whether the close of `generation` waits.
    #[inline]
    pub(super) fn holds(&self, generation: ConnectionGeneration) -> bool {
        self.of.contains(&generation)
    }

    /// `Lane::push_back`.
    pub(super) fn push_back(&mut self, input: Input) {
        if let Some(generation) = closing_generation(&input) {
            self.of.insert(generation);
        }
        self.lane.push_back(input);
    }

    /// `Lane::refuse_back`.
    pub(super) fn refuse_back(&mut self, input: Input) {
        if let Some(generation) = closing_generation(&input) {
            self.of.insert(generation);
        }
        self.lane.refuse_back(input);
    }

    /// `Lane::pop_front`.
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        let input = self.lane.pop_front()?;
        if let Some(generation) = closing_generation(&input) {
            self.of.remove(&generation);
        }
        Some(input)
    }

    /// `Lane::forget_refusals`.
    #[inline]
    pub(super) fn forget_refusals(&mut self) {
        self.lane.forget_refusals();
    }

    /// `Lane::clear`.
    pub(super) fn clear(&mut self) {
        self.lane.clear();
        self.of.clear();
    }

    /// `Lane::retain`. Tests.
    #[cfg(test)]
    pub(super) fn retain(&mut self, keep: impl FnMut(&Input) -> bool) {
        self.lane.retain(keep);
        self.of.clear();
        for generation in self.lane.iter().filter_map(closing_generation) {
            self.of.insert(generation);
        }
    }
}

impl Deref for Closes {
    type Target = Lane;

    #[inline]
    fn deref(&self) -> &Lane {
        &self.lane
    }
}

impl std::fmt::Debug for Closes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.lane.fmt(f)
    }
}

/// The lane of the frames' results, which says whether one of a connection
/// waits. An answer reads the results queued since the previous one, those
/// it has not read yet: many connections that close among the results of
/// the others read each of them once between them all.
#[derive(Default)]
pub(super) struct Results {
    lane: Lane,
    /// The results that left the lane, ever: that at index `i` is the
    /// `popped + i + 1`th queued.
    popped: u64,
    /// The rank of the last result read.
    read: u64,
    /// The rank of the last result read of each connection: one of them
    /// waits while it is past `popped`.
    last: BTreeMap<ConnectionGeneration, u64>,
}

impl Results {
    /// Whether a result of `generation` waits.
    pub(super) fn holds(&mut self, generation: ConnectionGeneration) -> bool {
        self.read_new();
        let held = self
            .last
            .get(&generation)
            .is_some_and(|rank| *rank > self.popped);
        #[cfg(test)]
        assert_eq!(
            held,
            self.lane
                .iter()
                .any(|input| result_of(input) == Some(generation)),
            "the results kept of {generation:?} are those that wait"
        );
        held
    }

    fn read_new(&mut self) {
        if self.lane.is_empty() {
            self.forget_read();
            return;
        }
        let first = self.read.max(self.popped);
        let unread = usize::try_from(first - self.popped).unwrap_or(usize::MAX);
        for input in self.lane.iter().skip(unread) {
            note_end_visited(1);
            self.read = self.read.max(self.popped) + 1;
            if let Some(generation) = result_of(input) {
                self.last.insert(generation, self.read);
            }
        }
        // The connections whose results all left go once they are more than
        // half of those kept: the readings that kept them pay for it.
        if self.last.len() > 2 * self.lane.len() {
            note_end_visited(self.last.len());
            let popped = self.popped;
            self.last.retain(|_, rank| *rank > popped);
        }
    }

    /// Nothing the lane holds has been read.
    fn forget_read(&mut self) {
        self.last.clear();
        self.read = self.popped;
    }

    /// `Lane::push_back`.
    #[inline]
    pub(super) fn push_back(&mut self, input: Input) {
        self.lane.push_back(input);
    }

    /// `Lane::refuse_back`.
    #[inline]
    pub(super) fn refuse_back(&mut self, input: Input) {
        self.lane.refuse_back(input);
    }

    /// `Lane::pop_front`.
    #[inline]
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        let input = self.lane.pop_front()?;
        self.popped += 1;
        Some(input)
    }

    /// `Lane::forget_refusals`.
    #[inline]
    pub(super) fn forget_refusals(&mut self) {
        self.lane.forget_refusals();
    }

    /// `Lane::clear`.
    pub(super) fn clear(&mut self) {
        self.lane.clear();
        self.forget_read();
    }
}

/// The connection whose frame `input` gives the result of.
fn result_of(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::FrameResult { connection, .. }
        | Input::Qos0EmitRefused { connection, .. }
        | Input::LiveRefused { connection, .. }
        | Input::OutputGone { connection, .. }
        | Input::ExchangesGone { connection, .. } => Some(connection.generation),
        _ => None,
    }
}

impl Deref for Results {
    type Target = Lane;

    #[inline]
    fn deref(&self) -> &Lane {
        &self.lane
    }
}

impl std::fmt::Debug for Results {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.lane.fmt(f)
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
    held: Counts,
}

/// The inputs an `Ordered` lane holds, queued, parked or aside, by what they
/// are charged to: a room is asked for each input queued, and one message may
/// have a hundred thousand of them wait.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    /// `is_reply`.
    replies: usize,
    /// `Runtime::writer_input`.
    of_writer: usize,
    deadlines: usize,
    /// `takes_ordinary_room`.
    ordinary: usize,
}

impl Counts {
    #[inline(always)]
    fn of(input: &Input) -> Self {
        Self {
            replies: usize::from(is_reply(input)),
            of_writer: usize::from(Runtime::writer_input(input)),
            deadlines: usize::from(matches!(input, Input::Deadline { .. })),
            ordinary: usize::from(takes_ordinary_room(input)),
        }
    }

    #[inline(always)]
    fn add(&mut self, one: Self) {
        self.replies += one.replies;
        self.of_writer += one.of_writer;
        self.deadlines += one.deadlines;
        self.ordinary += one.ordinary;
    }

    #[inline(always)]
    fn take(&mut self, one: Self) {
        self.replies -= one.replies;
        self.of_writer -= one.of_writer;
        self.deadlines -= one.deadlines;
        self.ordinary -= one.ordinary;
    }

    fn of_all<'a>(inputs: impl Iterator<Item = &'a Input>) -> Self {
        let mut counts = Self::default();
        inputs.for_each(|input| counts.add(Self::of(input)));
        counts
    }
}

/// An answer of the writer's business lane: a result of the store or the
/// page of a Will read, whose room in the writer's reply storage it holds
/// until its disposition (`Runtime::reply_room`).
#[inline(always)]
fn is_reply(input: &Input) -> bool {
    matches!(input, Input::StoreResult { .. } | Input::WillPage { .. })
}

/// Whether `input` takes ordinary room (`Runtime::ordinary_room`): the
/// answers of the writer, the deadlines and the continuations keep their
/// own charge, wherever they wait.
#[inline(always)]
fn takes_ordinary_room(input: &Input) -> bool {
    !Runtime::writer_input(input)
        && !matches!(input, Input::Deadline { .. } | Input::Continue { .. })
}

impl Ordered {
    /// One more input held.
    #[inline(always)]
    fn enter(&mut self, input: &Input) {
        self.held.add(Counts::of(input));
    }

    /// One input less.
    #[inline(always)]
    fn leave(&mut self, input: &Input) {
        self.held.take(Counts::of(input));
    }

    #[inline]
    pub(super) fn push_back(&mut self, input: Input) {
        self.enter(&input);
        self.queue.push_back(input);
    }

    /// An input ahead of everything, a parked head included.
    #[inline]
    pub(super) fn push_front(&mut self, input: Input) {
        self.enter(&input);
        self.queue.push_front(input);
        if let Some((index, _)) = self.parked.as_mut() {
            *index += 1;
        }
    }

    /// The answers of the writer's business lane held.
    #[inline]
    pub(super) fn replies(&self) -> usize {
        self.held.replies
    }

    /// The answers and the pages of the writer held (`Runtime::writer_input`).
    #[inline]
    pub(super) fn of_writer(&self) -> usize {
        self.held.of_writer
    }

    /// The deadlines held.
    #[inline]
    pub(super) fn deadlines(&self) -> usize {
        self.held.deadlines
    }

    /// The inputs held that take ordinary room.
    #[inline]
    pub(super) fn ordinary(&self) -> usize {
        self.held.ordinary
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
        self.leave(&input);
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
        self.enter(&input);
        self.queue.push_front(input);
        self.parked = Some((0, park));
    }

    /// A refused input with no order among the others waits aside.
    pub(super) fn park_aside(&mut self, input: Input, park: Park) {
        self.enter(&input);
        self.aside.push((input, park));
    }

    /// The inputs waiting aside.
    pub(super) fn aside(&self) -> &[(Input, Park)] {
        &self.aside
    }

    /// Takes the inputs aside that `released` says may go back to the
    /// lane, at its back, in the order of the swap removal. Called only
    /// while some wait. How many went back. A session open never waits
    /// here: it waits in the lifecycle queue.
    #[cold]
    pub(super) fn release_aside(&mut self, mut released: impl FnMut(&Park) -> bool) -> usize {
        let mut index = 0;
        let mut back = 0;
        while index < self.aside.len() {
            if released(&self.aside[index].1) {
                let (input, _) = self.aside.swap_remove(index);
                self.queue.push_back(input);
                back += 1;
            } else {
                index += 1;
            }
        }
        back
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
        self.held = Counts::default();
    }

    /// The counts made again after a removal by predicate.
    fn recount(&mut self) {
        self.held = Counts::of_all(self.all());
    }

    /// Every queued input, out of the lane, in order. Tests.
    #[cfg(test)]
    pub(super) fn drain(
        &mut self,
        all: std::ops::RangeFull,
    ) -> std::collections::vec_deque::Drain<'_, Input> {
        self.parked = None;
        self.held = Counts::of_all(self.aside.iter().map(|(input, _)| input));
        self.queue.drain(all)
    }

    /// The queued input at `index`, out of the lane. Tests.
    #[cfg(test)]
    pub(super) fn remove(&mut self, index: usize) -> Option<Input> {
        let input = self.queue.remove(index)?;
        self.leave(&input);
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
        let mut lane = Self {
            queue,
            ..Self::default()
        };
        lane.recount();
        lane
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
    use mqttiumd_contract::capacity::{BoundedVec, WorkUnits};
    use mqttiumd_contract::ids::{
        ConnectionGeneration, ContinuationId, DeadlineToken, EffectId, EffectSeq, LogicalOwnerId,
        LogicalTime, Revision, RunEpoch, SessionId,
    };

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
        assert_eq!(lane.release_aside(|_| true), 1);
        assert_eq!((lane.len(), lane.aside().len()), (1, 0));
    }

    /// A whole release puts the inputs released back in the order the
    /// swap removal gives them; the others stay aside.
    #[test]
    fn a_whole_release_puts_the_inputs_back_in_the_order_of_its_swap_removal() {
        // Each park names its input (`free`), so that the release can
        // choose: 1, 2, 5 and 6 are released, 3 and 4 kept.
        let named = |n: usize| Park { free: n, ..park() };
        let mut lane = Ordered::default();
        for n in 1..=6u64 {
            lane.park_aside(input(n), named(n as usize));
        }
        let back = lane.release_aside(|p| [1, 2, 5, 6].contains(&p.free));
        assert_eq!(back, 4);
        let mut queued = Vec::new();
        while let Some(input) = lane.pop_front() {
            queued.push(input);
        }
        // Visits: 1 taken (6 moves to its place), 6 taken (5 moves), 5
        // taken (4 moves), 4 kept, 2 taken (3 moves), 3 kept.
        assert!(
            queued
                .iter()
                .eq([input(1), input(6), input(5), input(2)].iter())
        );
        assert!(
            lane.aside()
                .iter()
                .map(|(i, _)| i)
                .eq([input(4), input(3)].iter())
        );
    }

    /// Whatever comes in, waits, leaves or is dropped, each count is what a
    /// scan of the queue and of the inputs aside finds.
    #[test]
    fn the_counts_are_what_a_scan_finds() {
        let roomless = || Input::Continue {
            continuation: ContinuationId::new(0),
            budget: WorkUnits::new(1),
        };
        let effect = || EffectId {
            epoch: RunEpoch::new(0),
            owner: LogicalOwnerId::new(0),
            sequence: EffectSeq::new(0),
        };
        let page = || Input::WillPage {
            effect: effect(),
            items: BoundedVec::with_capacity(1).unwrap(),
            next: None,
            next_due: None,
        };
        let work = || Input::WorkPage {
            effect: effect(),
            session: SessionId::new(0),
            items: BoundedVec::with_capacity(1).unwrap(),
            next: None,
            left_out: 0,
            frontier: None,
            read_rev: Revision::new(0),
        };
        let deadline = || Input::Deadline {
            token: DeadlineToken::new(0),
            now: LogicalTime::new(0),
        };
        let takes_room = |held: &Input| matches!(held, Input::ConnectionClosed { .. });
        let mut lane = Ordered::default();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut waited = 0;
        for n in 0..5_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let next = match state >> 32 & 7 {
                0 => roomless(),
                1 => page(),
                2 => work(),
                3 => deadline(),
                _ => input(n),
            };
            match state % 9 {
                0..=2 => lane.push_back(next),
                3 => lane.push_front(next),
                4 | 5 => {
                    if let Some(taken) = lane.pop_front() {
                        lane.park_aside(taken, park());
                    }
                }
                6 => {
                    lane.pop_front();
                }
                7 if state >> 40 & 7 == 0 => {
                    lane.release_aside(|_| true);
                }
                8 if state >> 40 & 15 == 0 => lane.retain(takes_room),
                8 if state >> 40 & 63 == 1 => lane.clear(),
                _ => {}
            }
            let scan = |of: &dyn Fn(&Input) -> bool| lane.all().filter(|held| of(held)).count();
            assert_eq!(
                (lane.ordinary(), lane.deadlines()),
                (scan(&takes_room), scan(&|held| *held == deadline()))
            );
            let (replies, works) = (scan(&|held| *held == page()), scan(&|held| *held == work()));
            assert_eq!(
                (lane.replies(), lane.of_writer()),
                (replies, replies + works)
            );
            waited += usize::from(lane.aside().iter().any(|(held, _)| takes_room(held)));
        }
        assert!(waited > 1_000, "inputs waited aside: {waited}");
    }

    /// Whatever comes in, is refused, leaves or is dropped, the look-up of
    /// a connection's close answers what a scan of the lane does.
    #[test]
    fn the_lane_of_closes_holds_what_a_scan_finds() {
        let close = |n: u64| Input::ConnectionClosed {
            connection: ConnectionGeneration::new(n),
        };
        let mut closes = Closes::new(16);
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..5_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let n = state >> 32 & 15;
            let waits = closes.holds(ConnectionGeneration::new(n));
            match state % 7 {
                0..=2 if !waits => closes.push_back(close(n)),
                3 | 4 => {
                    if let Some(input) = closes.pop_front()
                        && state >> 40 & 1 == 0
                    {
                        closes.refuse_back(input);
                    }
                }
                5 if state >> 40 & 15 == 0 => closes.clear(),
                _ => {}
            }
            for n in 0..16 {
                assert_eq!(
                    closes.holds(ConnectionGeneration::new(n)),
                    closes.iter().any(|input| *input == close(n)),
                    "connection {n} in {closes:?}"
                );
            }
        }
    }
}
