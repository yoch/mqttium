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
use std::collections::{BTreeMap, VecDeque};
use std::ops::Deref;

#[derive(Default)]
pub(super) struct Lane {
    queue: VecDeque<Input>,
    refused: usize,
    /// The inputs refused in place (`refuse_in_place`) since the last
    /// release: the first ones of the queue, in their order, counted as
    /// refused.
    refused_front: usize,
    /// Of those, the ones already tried in this pass, skipped by
    /// `pop_front` until the next pass (`new_pass`).
    skipped: usize,
}

impl Lane {
    /// A new input: the lane's inputs may all be tried again.
    #[inline]
    pub(super) fn push_back(&mut self, input: Input) {
        self.queue.push_back(input);
        self.refused = 0;
        self.refused_front = 0;
    }

    /// An input refused by an attempt waits in its place: the lane keeps
    /// its order (the ends, record 0069, parked opens), the next attempts
    /// of the pass take the inputs behind it, and the next pass tries it
    /// again first.
    #[inline]
    pub(super) fn refuse_in_place(&mut self, input: Input) {
        self.queue.insert(self.skipped, input);
        self.skipped += 1;
        self.refused_front += 1;
    }

    /// A new pass: the inputs refused in place are tried again first, in
    /// their order; they stay counted as refused until a release.
    #[inline]
    pub(super) fn new_pass(&mut self) {
        self.skipped = 0;
    }

    /// An input refused by an attempt waits at the back for a release.
    #[inline]
    pub(super) fn refuse_back(&mut self, input: Input) {
        self.queue.push_back(input);
        self.refused = (self.refused + 1).min(self.queue.len() - self.refused_front);
    }

    /// The inputs no attempt refused since the last release.
    #[inline]
    pub(super) fn untried(&self) -> usize {
        self.queue
            .len()
            .saturating_sub(self.refused)
            .saturating_sub(self.refused_front)
    }

    /// Whether an input is left to try in this pass.
    #[inline]
    pub(super) fn has_next(&self) -> bool {
        self.skipped < self.queue.len()
    }

    /// A release: every input may be tried again.
    #[inline]
    pub(super) fn forget_refusals(&mut self) {
        self.refused = 0;
        self.refused_front = 0;
    }

    /// Whether the input at `index` is one of the refused ones.
    #[inline]
    fn is_refused(&self, index: usize) -> bool {
        index < self.queue.len()
            && (index < self.refused_front
                || index >= self.queue.len() - self.refused.min(self.queue.len()))
    }

    /// The next input not yet tried in this pass, out of the lane.
    #[inline]
    pub(super) fn pop_front(&mut self) -> Option<Input> {
        let index = self.skipped;
        if index >= self.queue.len() {
            return None;
        }
        if index < self.refused_front {
            self.refused_front -= 1;
        } else if self.is_refused(index) {
            self.refused -= 1;
        }
        if index == 0 {
            self.queue.pop_front()
        } else {
            self.queue.remove(index)
        }
    }

    /// The input at `index`, out of the lane. Tests.
    #[cfg(test)]
    pub(super) fn remove(&mut self, index: usize) -> Option<Input> {
        if index < self.skipped {
            self.skipped -= 1;
        }
        if index < self.refused_front {
            self.refused_front -= 1;
        } else if self.is_refused(index) {
            self.refused -= 1;
        }
        self.queue.remove(index)
    }

    /// Moves the input at `from` to `to`, earlier in the lane: it may be
    /// tried again. A move into the refused inputs at the back forgets the
    /// refusals, so that the refused ones stay the last.
    pub(super) fn move_earlier(&mut self, from: usize, to: usize) {
        if to >= from || from >= self.queue.len() {
            return;
        }
        // Moved, the lane's refusals are forgotten: what moves may be
        // tried at once, and the counts stay those of a lane in order.
        let input = self.queue.remove(from).expect("an input at the index");
        self.queue.insert(to, input);
        self.refused = 0;
        self.refused_front = 0;
        self.skipped = 0;
    }

    /// Keeps the inputs `keep` accepts, the refused ones still counted.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&Input) -> bool) {
        let first_refused = self.queue.len() - self.refused.min(self.queue.len());
        let front = self.refused_front;
        let skipped = self.skipped;
        let mut index = 0;
        let mut refused = 0;
        let mut kept_front = 0;
        let mut kept_skipped = 0;
        self.queue.retain(|input| {
            let kept = keep(input);
            if kept && index < front {
                kept_front += 1;
                if index < skipped {
                    kept_skipped += 1;
                }
            } else if kept && index >= first_refused {
                refused += 1;
            }
            index += 1;
            kept
        });
        self.refused = refused;
        self.refused_front = kept_front;
        self.skipped = kept_skipped;
    }

    /// Every input, out of the lane.
    pub(super) fn clear(&mut self) {
        self.queue.clear();
        self.refused = 0;
        self.refused_front = 0;
        self.skipped = 0;
    }

    /// The refusals counted. Tests.
    #[cfg(test)]
    pub(super) fn refused(&self) -> usize {
        (self.refused + self.refused_front).min(self.queue.len())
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
        Self {
            queue,
            refused: 0,
            refused_front: 0,
            skipped: 0,
        }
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
        *counter = counter
            .checked_add(1)
            .ok_or_else(|| Failure::plain("release_counter_exhausted"))?;
        Ok(())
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

/// What the drain for a parked open reads of an open (record 0069, parked
/// opens): its connection, Client Identifier, Clean Start and observation.
#[derive(Debug, Clone)]
pub(super) struct OpenTerms {
    pub(super) connection: ConnectionGeneration,
    pub(super) client_id: mqttiumd_contract::packet::SharedBytes,
    pub(super) clean_start: bool,
    pub(super) now: Option<u64>,
}

impl OpenTerms {
    /// The terms of a session open.
    pub(super) fn of(input: &Input) -> Option<Self> {
        match input {
            Input::OpenSession {
                connection,
                client_id,
                clean_start,
                ..
            } => Some(Self {
                connection: *connection,
                client_id: client_id.clone(),
                clean_start: *clean_start,
                now: None,
            }),
            Input::OpenSessionAt {
                connection,
                client_id,
                clean_start,
                now,
                ..
            }
            | Input::OpenSessionWillAt {
                connection,
                client_id,
                clean_start,
                now,
                ..
            } => Some(Self {
                connection: *connection,
                client_id: client_id.clone(),
                clean_start: *clean_start,
                now: Some(*now),
            }),
            _ => None,
        }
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
    /// The session opens refused that wait for a release, by the number
    /// of their CONNECT (ADR 0069, parked opens): one queue in arrival
    /// order, apart from the inputs aside.
    opens: BTreeMap<u64, (Input, Park)>,
    /// The number of each open in `opens`, by its connection.
    open_numbers: BTreeMap<ConnectionGeneration, u64>,
    /// The opens released and put back at the front of the queue, by their
    /// connection, with their number: they are taken first, oldest first.
    ready: BTreeMap<ConnectionGeneration, u64>,
    /// The same released opens by number, with what the drain for a parked
    /// open reads of each: in order without a walk of the queue.
    ready_numbers: BTreeMap<u64, OpenTerms>,
    /// An actual admission of a parked open while an end waited owes the
    /// ends the next cohort (ADR 0069, parked opens): until an end is
    /// admitted, or none waits any more, parked opens are not offered
    /// first.
    ends_turn: bool,
    /// An end was admitted in this pass under an owed turn: the ends had
    /// their cohort, up to the places the lifecycle gave them, once the
    /// pass ends.
    ends_served: bool,
    /// A parked open was admitted after the ends were served in this pass,
    /// while ends still wait: the ends are owed the next cohort again.
    owed_again: bool,
    /// Inputs looked at or moved by the release of opens: what a test
    /// bounds.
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
    /// lane, at its back. Called only while some wait.
    /// How many went back.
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

    /// A refused session open waits for its release in the queue of parked
    /// opens, by the number of its CONNECT (`number`).
    pub(super) fn park_open(&mut self, number: u64, input: Input, park: Park) {
        debug_assert!(is_open(&input), "only an open waits among the parked opens");
        if let Some(connection) = open_connection(&input) {
            self.open_numbers.insert(connection, number);
        }
        if let Some((replaced, _)) = self.opens.insert(number, (input, park)) {
            // One request, one number: never two opens under one.
            debug_assert!(false, "two parked opens of one number: {replaced:?}");
        }
    }

    /// Whether a parked open waits for its release.
    #[inline]
    pub(super) fn has_parked_opens(&self) -> bool {
        !self.opens.is_empty()
    }

    /// How many parked opens wait for their release.
    #[inline]
    pub(super) fn parked_open_count(&self) -> usize {
        self.opens.len()
    }

    /// The parked opens, by number.
    pub(super) fn parked_opens(&self) -> impl Iterator<Item = (u64, &Input, &Park)> {
        self.opens
            .iter()
            .map(|(number, (input, park))| (*number, input, park))
    }

    /// Whether released opens wait at the front of the queue.
    #[inline]
    pub(super) fn has_ready_opens(&self) -> bool {
        !self.ready.is_empty()
    }

    /// The released opens by number, with their terms, oldest first.
    pub(super) fn ready_opens(&self) -> impl Iterator<Item = (u64, &OpenTerms)> {
        self.ready_numbers
            .iter()
            .map(|(number, terms)| (*number, terms))
    }

    /// The place in the queue of the oldest released open, and its number.
    /// The released opens are at the front of the queue, oldest first, with
    /// at most the inputs pushed at the front since ahead of them: the
    /// walk stops at the first.
    fn ready_index(&self) -> Option<(usize, u64)> {
        if self.ready.is_empty() {
            return None;
        }
        self.queue.iter().enumerate().find_map(|(index, input)| {
            let number = self.ready.get(&open_connection(input)?)?;
            Some((index, *number))
        })
    }

    /// The oldest released open, with its number. A parked head before it
    /// keeps its place, as before any input pushed at the front.
    pub(super) fn ready_front(&self) -> Option<(&Input, u64)> {
        let (index, number) = self.ready_index()?;
        if self.parked.as_ref().is_some_and(|(at, _)| *at < index) {
            return None;
        }
        Some((&self.queue[index], number))
    }

    /// Takes the oldest released open out of the queue, to be stepped.
    pub(super) fn take_ready_front(&mut self) -> Option<Input> {
        let (index, _) = self.ready_index()?;
        if self.parked.as_ref().is_some_and(|(at, _)| *at < index) {
            return None;
        }
        self.remove_at(index)
    }

    /// The input at `index`, out of the queue; a parked head after it keeps
    /// its place.
    fn remove_at(&mut self, index: usize) -> Option<Input> {
        let input = self.queue.remove(index)?;
        self.replies -= usize::from(is_reply(&input));
        match self.parked {
            Some((at, _)) if at == index => self.parked = None,
            Some((ref mut at, _)) if *at > index => *at -= 1,
            _ => {}
        }
        Some(input)
    }

    /// The open of `connection`, taken from the queue to be stepped, is no
    /// longer a released open. Whether it was one.
    #[inline]
    pub(super) fn taken_open(&mut self, connection: ConnectionGeneration) -> bool {
        match self.ready.remove(&connection) {
            Some(number) => {
                self.ready_numbers.remove(&number);
                true
            }
            None => false,
        }
    }

    /// Whether the ends are owed the next cohort.
    #[inline]
    pub(super) fn ends_turn(&self) -> bool {
        self.ends_turn
    }

    /// A parked open was admitted while an end waits: the ends are owed
    /// the next cohort (again, if they had theirs in this pass).
    pub(super) fn owe_ends_turn(&mut self) {
        if self.ends_served {
            self.owed_again = true;
        } else {
            self.ends_turn = true;
        }
    }

    /// An end was admitted: under an owed turn, the ends are being served.
    pub(super) fn end_admitted(&mut self) {
        if self.ends_turn {
            self.ends_served = true;
        }
    }

    /// A pass ended: if the ends were served under the turn, they had
    /// their cohort, and the turn is owed only if a parked open was
    /// admitted ahead of waiting ends since.
    pub(super) fn pass_ended(&mut self) {
        if self.ends_served {
            self.ends_turn = self.owed_again;
            self.ends_served = false;
            self.owed_again = false;
        }
    }

    /// No end waits: no turn is owed.
    pub(super) fn lapse_ends_turn(&mut self) {
        self.ends_turn = false;
        self.ends_served = false;
        self.owed_again = false;
    }

    /// Owes the ends the next cohort, by hand (tests).
    #[cfg(test)]
    pub(super) fn set_ends_turn(&mut self, owed: bool) {
        self.ends_turn = owed;
    }

    /// Drops the parked or released open of a closed `connection`: either
    /// leaves the lane at once, so that no stale entry stands before the
    /// released opens behind it.
    pub(super) fn forget_open(&mut self, connection: ConnectionGeneration) {
        if let Some(number) = self.open_numbers.remove(&connection) {
            self.opens.remove(&number);
        }
        if let Some(number) = self.ready.remove(&connection) {
            self.ready_numbers.remove(&number);
            if let Some(index) = self
                .queue
                .iter()
                .position(|input| open_connection(input) == Some(connection))
            {
                self.remove_at(index);
            }
        }
    }

    /// Releases the parked opens that `released` says may go and that
    /// `eligible` accepts (an ineligible one stays parked, so that it holds
    /// no place before a younger one): each goes to the front of the queue,
    /// with the opens released before it, oldest first. One pass over the
    /// parked opens and over the front of the queue up to the released
    /// opens there. How many were released.
    #[cold]
    pub(super) fn release_opens(
        &mut self,
        mut released: impl FnMut(&Park) -> bool,
        mut eligible: impl FnMut(&Input) -> bool,
    ) -> usize {
        #[cfg(test)]
        {
            self.work += self.opens.len() as u64;
        }
        let going: Vec<u64> = self
            .opens
            .iter()
            .filter(|(_, (input, park))| released(park) && eligible(input))
            .map(|(number, _)| *number)
            .collect();
        if going.is_empty() {
            return 0;
        }
        // The opens released before, wherever inputs pushed at the front
        // put them, oldest first: they leave the queue to be merged.
        let mut front: Vec<(u64, Input)> = Vec::new();
        let mut index = 0;
        while front.len() < self.ready.len() && index < self.queue.len() {
            #[cfg(test)]
            {
                self.work += 1;
            }
            let number = open_connection(&self.queue[index]).and_then(|c| self.ready.get(&c));
            match number {
                Some(number) => {
                    let number = *number;
                    let input = self.remove_at(index).expect("a released open");
                    front.push((number, input));
                }
                None => index += 1,
            }
        }
        let mut merged: Vec<(u64, Input)> = Vec::with_capacity(front.len() + going.len());
        let mut earlier = front.into_iter().peekable();
        for number in &going {
            let (input, _) = self.opens.remove(number).expect("a parked open");
            if let Some(connection) = open_connection(&input) {
                self.open_numbers.remove(&connection);
                self.ready.insert(connection, *number);
            }
            if let Some(terms) = OpenTerms::of(&input) {
                self.ready_numbers.insert(*number, terms);
            }
            while let Some(before) = earlier.next_if(|(other, _)| other < number) {
                merged.push(before);
            }
            merged.push((*number, input));
        }
        merged.extend(earlier);
        #[cfg(test)]
        {
            self.work += 2 * merged.len() as u64;
        }
        for (_, input) in merged.into_iter().rev() {
            self.push_front(input);
        }
        going.len()
    }

    /// The parked opens whose release came, by `released`, and that
    /// `eligible` accepts: those a release would take.
    pub(super) fn parked_opens_released(
        &self,
        mut released: impl FnMut(&Park) -> bool,
        mut eligible: impl FnMut(&Input) -> bool,
    ) -> usize {
        self.opens
            .values()
            .filter(|(input, park)| released(park) && eligible(input))
            .count()
    }

    /// The inputs queued, parked and aside included.
    #[inline]
    pub(super) fn total(&self) -> usize {
        self.queue.len() + self.aside.len() + self.opens.len()
    }

    /// Every input, the queued ones in order, then those aside, then the
    /// parked opens.
    pub(super) fn all(&self) -> impl Iterator<Item = &Input> {
        self.queue
            .iter()
            .chain(self.aside.iter().map(|(input, _)| input))
            .chain(self.opens.values().map(|(input, _)| input))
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
        let numbers = &mut self.open_numbers;
        self.opens.retain(|_, (input, _)| {
            let kept = keep(input);
            if !kept && let Some(connection) = open_connection(input) {
                numbers.remove(&connection);
            }
            kept
        });
        let queue = &self.queue;
        self.ready.retain(|connection, _| {
            queue
                .iter()
                .any(|q| open_connection(q) == Some(*connection))
        });
        let ready = &self.ready;
        self.ready_numbers
            .retain(|_, terms| ready.contains_key(&terms.connection));
        self.recount();
    }

    /// Every input, out of the lane, parks forgotten.
    pub(super) fn clear(&mut self) {
        self.queue.clear();
        self.parked = None;
        self.aside.clear();
        self.opens.clear();
        self.open_numbers.clear();
        self.ready.clear();
        self.ready_numbers.clear();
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

/// Every input, the queued ones in order, then those aside, then the
/// parked opens.
impl IntoIterator for Ordered {
    type Item = Input;
    type IntoIter = std::iter::Chain<
        std::iter::Chain<
            std::collections::vec_deque::IntoIter<Input>,
            std::iter::Map<std::vec::IntoIter<(Input, Park)>, fn((Input, Park)) -> Input>,
        >,
        std::iter::Map<
            std::collections::btree_map::IntoValues<u64, (Input, Park)>,
            fn((Input, Park)) -> Input,
        >,
    >;

    fn into_iter(self) -> Self::IntoIter {
        let aside: fn((Input, Park)) -> Input = |(input, _)| input;
        self.queue
            .into_iter()
            .chain(self.aside.into_iter().map(aside))
            .chain(self.opens.into_values().map(aside))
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
            opens: BTreeMap::new(),
            open_numbers: BTreeMap::new(),
            ready: BTreeMap::new(),
            ready_numbers: BTreeMap::new(),
            ends_turn: false,
            ends_served: false,
            owed_again: false,
            #[cfg(test)]
            work: 0,
        }
    }
}

impl std::fmt::Debug for Ordered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.parked.is_none() && self.aside.is_empty() && self.opens.is_empty() {
            return self.queue.fmt(f);
        }
        f.debug_struct("Ordered")
            .field("queue", &self.queue)
            .field("parked", &self.parked)
            .field("aside", &self.aside)
            .field("opens", &self.opens)
            .field("ready", &self.ready)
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
        assert_eq!(lane.release_aside(|_| true), 1);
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

    /// Each park names its input (`free`), so that a release can choose.
    fn named(n: usize) -> Park {
        Park { free: n, ..park() }
    }

    /// Parked opens wait apart from the inputs aside, in the order of
    /// their numbers whatever the order they were parked in; those
    /// released go to the front of the queue, oldest first, ahead of every
    /// input but a parked head's turn, and the released ones already there
    /// keep their order with them. Nothing lost, nothing taken twice.
    #[test]
    fn parked_opens_go_back_to_the_front_in_the_order_of_their_connects() {
        let mut lane = Ordered::default();
        lane.push_back(input(100));
        lane.push_back(open(90));
        lane.park_aside(input(101), park());
        lane.park_open(7, open(7), named(7));
        lane.park_open(3, open(3), named(3));
        lane.park_open(5, open(5), named(5));
        assert_eq!(lane.total(), 6);
        assert_eq!(lane.parked_opens_released(|p| p.free != 5, |_| true), 2);
        assert_eq!(lane.release_opens(|p| p.free != 5, |_| true), 2);
        assert_eq!(lane.ready_front().map(|(_, number)| number), Some(3));
        lane.park_open(4, open(4), named(4));
        assert_eq!(lane.release_opens(|p| p.free == 4, |_| true), 1);
        assert_eq!(lane.total(), 7, "nothing lost, nothing doubled");
        let mut queued = Vec::new();
        while let Some(input) = lane.pop_front() {
            if let Some(connection) = open_connection(&input) {
                lane.taken_open(connection);
            }
            queued.push(input);
        }
        assert!(
            queued
                .iter()
                .eq([open(3), open(4), open(7), input(100), open(90)].iter())
        );
        assert!(!lane.has_ready_opens());
        let left: Vec<u64> = lane.parked_opens().map(|(number, _, _)| number).collect();
        assert_eq!(left, [5]);
    }

    /// A parked head stays where it is: released opens go ahead of it, as
    /// any input pushed at the front does, and the head stays parked.
    #[test]
    fn released_opens_go_ahead_of_a_parked_head_and_keep_it_parked() {
        let mut lane = Ordered::default();
        lane.push_back(input(100));
        let head = lane.pop_front().unwrap();
        lane.park_front(head, park());
        lane.park_open(1, open(1), park());
        assert_eq!(lane.release_opens(|_| true, |_| true), 1);
        assert_eq!(lane.parked().map(|(at, _)| *at), Some(1));
        assert_eq!(lane.ready_front().map(|(_, number)| number), Some(1));
    }

    /// The open of a closed connection leaves at once: parked, it leaves
    /// the lane; released, it is no longer counted at the front.
    #[test]
    fn a_closed_connections_open_is_forgotten_at_once() {
        let mut lane = Ordered::default();
        lane.park_open(1, open(1), park());
        lane.park_open(2, open(2), named(2));
        assert_eq!(lane.release_opens(|p| p.free == 2, |_| true), 1);
        lane.forget_open(ConnectionGeneration::new(1));
        lane.forget_open(ConnectionGeneration::new(2));
        assert!(!lane.has_parked_opens());
        assert!(!lane.has_ready_opens());
        assert_eq!(lane.total(), 0, "the released one is left in the queue");
    }

    /// Within one whole release, every input released goes to the back in
    /// the order the swap removal gives them; the same are left aside.
    #[test]
    fn a_whole_release_puts_the_inputs_back_in_the_order_of_its_swap_removal() {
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

    /// A wave of parked opens released by one answer goes back in work
    /// linear in the parked opens: 4 096 opens beside a queue of 3 000
    /// inputs, of which 64 released opens already at the front. Counted
    /// in test builds: the parked opens looked at and the opens moved.
    #[test]
    fn a_wave_of_released_opens_goes_back_in_linear_work() {
        const PARKED: u64 = 4_096;
        const QUEUED: u64 = 3_000;
        const READY: u64 = 64;
        let mut lane = Ordered::default();
        for n in 0..QUEUED {
            lane.push_back(input(1_000_000 + n));
        }
        for n in 0..READY {
            lane.park_open(2 * n + 1, open(2 * n + 1), named(1));
        }
        assert_eq!(
            lane.release_opens(|p| p.free == 1, |_| true),
            READY as usize
        );
        for n in 0..PARKED {
            lane.park_open(2 * n + 2, open(2 * n + 2), park());
        }
        lane.work = 0;
        assert_eq!(lane.release_opens(|_| true, |_| true), PARKED as usize);
        let work = lane.work;
        let mut last = 0;
        let mut count = 0;
        while let Some(queued) = lane.pop_front() {
            count += 1;
            if let Some(connection) = open_connection(&queued) {
                let number = connection.get();
                assert!(number > last, "open {number} after {last}");
                last = number;
            }
        }
        assert_eq!(count, PARKED + QUEUED + READY);
        assert!(
            work <= 4 * (PARKED + READY),
            "{work} looked at or moved for {} opens",
            PARKED + READY
        );
    }

    /// A released open whose connection closed, or an input pushed at the
    /// front, does not hide the released opens behind it: the oldest one
    /// is still the one offered, and one released later goes behind it.
    #[test]
    fn a_stale_or_pushed_front_input_hides_no_released_open() {
        let mut lane = Ordered::default();
        lane.park_open(1, open(1), park());
        lane.park_open(2, open(2), park());
        assert_eq!(lane.release_opens(|_| true, |_| true), 2);
        lane.forget_open(ConnectionGeneration::new(1));
        assert_eq!(
            lane.ready_front().map(|(_, number)| number),
            Some(2),
            "the closed open hides the next one"
        );
        lane.park_open(3, open(3), park());
        assert_eq!(lane.release_opens(|_| true, |_| true), 1);
        lane.push_front(input(99));
        assert_eq!(
            lane.ready_front().map(|(_, number)| number),
            Some(2),
            "an input pushed at the front hides the released opens"
        );
        let opens: Vec<u64> = lane
            .iter()
            .filter_map(|input| open_connection(input).map(|c| c.get()))
            .collect();
        assert_eq!(opens, [2, 3], "a closed open is left, or the order is lost");
    }
}
