//! The subscription changes that are with the store together, one for each
//! session at most: one commit takes several.
//!
//! Each names the subscriptions of its own session, so they do not disturb
//! each other. What names the number of all the subscriptions, or may move it
//! unseen, waits until none is in flight. The group closes as soon as something
//! waits for its end: from then on no change goes, so nothing waits for ever.
use super::pubsub::Control;
use super::*;

/// The most changes with the store at the same time: what the writer gives to
/// SQLite in one commit.
pub const MAX_CHANGES_TOGETHER: usize = 64;

#[derive(Debug)]
pub(super) struct Changes {
    /// In the order of their sessions.
    in_flight: alloc::vec::Vec<(SessionId, alloc::boxed::Box<Control>)>,
    /// Something waits for their end.
    closed: bool,
    /// The starts and the ends so far.
    counted: u64,
}

impl Changes {
    pub(super) const fn new() -> Self {
        Self {
            in_flight: alloc::vec::Vec::new(),
            closed: false,
            counted: 0,
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }
    pub(super) fn len(&self) -> usize {
        self.in_flight.len()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &Control> {
        self.in_flight.iter().map(|(_, control)| &**control)
    }
    /// Whether one more may join them.
    pub(super) fn open(&self) -> bool {
        !self.closed && self.in_flight.len() < MAX_CHANGES_TOGETHER
    }
    /// Something waits for their end: no other joins them.
    pub(super) fn close(&mut self) {
        self.closed = !self.in_flight.is_empty();
    }
    pub(super) fn closed(&self) -> bool {
        self.closed
    }
    /// The subscriptions that they add, at most. What they remove is not
    /// known to be free: the answers may come in another order.
    pub(super) fn added(&self) -> usize {
        self.iter().map(|control| control.adds).sum()
    }
    fn place(&self, session: SessionId) -> Result<usize, usize> {
        self.in_flight.binary_search_by_key(&session, |(of, _)| *of)
    }
    pub(super) fn of(&self, session: SessionId) -> Option<&Control> {
        let place = self.place(session).ok()?;
        Some(&*self.in_flight[place].1)
    }
    pub(super) fn by_operation(&self, operation: OperationId) -> Option<&Control> {
        self.iter().find(|c| c.in_flight.operation == operation)
    }
    pub(super) fn by_operation_mut(&mut self, operation: OperationId) -> Option<&mut Control> {
        (self.in_flight.iter_mut())
            .map(|(_, control)| &mut **control)
            .find(|c| c.in_flight.operation == operation)
    }
    pub(super) fn by_deadline(&self, token: DeadlineToken) -> Option<&Control> {
        self.iter().find(|c| c.in_flight.deadline() == Some(token))
    }
    pub(super) fn push(&mut self, control: alloc::boxed::Box<Control>) -> Result<(), CoreFault> {
        let Err(place) = self.place(control.session) else {
            return Err(CoreFault::StalePlan);
        };
        self.in_flight
            .try_reserve(1)
            .map_err(|_| CoreFault::AllocationFailed)?;
        self.in_flight.insert(place, (control.session, control));
        self.counted = self.counted.wrapping_add(1);
        Ok(())
    }
    pub(super) fn take(&mut self, session: SessionId) -> Option<alloc::boxed::Box<Control>> {
        let place = self.place(session).ok()?;
        let (_, control) = self.in_flight.remove(place);
        self.closed &= !self.in_flight.is_empty();
        self.counted = self.counted.wrapping_add(1);
        Some(control)
    }
}

impl Owner {
    /// What a plan answers when only the changes in flight hold it: it asks for
    /// their end last, after all that it needs. The step closes the group.
    pub(super) fn after_changes(draft: &mut Draft) -> Stop {
        draft.changes_awaited = true;
        pubsub::blocked()
    }
    /// The end of a session with subscriptions moves the number of all the
    /// subscriptions, which the changes in flight would not see: it waits for
    /// their end.
    pub(super) fn no_change_in_flight(&self, draft: &mut Draft) -> Result<(), Stop> {
        if self.pubsub.changes.is_empty() {
            Ok(())
        } else {
            Err(Self::after_changes(draft))
        }
    }
    /// The command of a message names the number of all the subscriptions, which
    /// the answer to a change or to the end of a session with subscriptions
    /// may move: it waits for them, when it goes and when it is sent again.
    pub(super) fn routes_at_rest(&self, draft: &mut Draft) -> Result<(), Stop> {
        if self.lifecycle_mutates_routes() {
            return Err(pubsub::blocked());
        }
        self.no_change_in_flight(draft)
    }
    /// Whether subscription changes are with the store, and whether others may
    /// join them.
    #[must_use]
    pub fn changes_in_flight(&self) -> ChangesInFlight {
        match (self.pubsub.changes.is_empty(), self.pubsub.changes.closed()) {
            (true, _) => ChangesInFlight::None,
            (false, false) => ChangesInFlight::Open,
            (false, true) => ChangesInFlight::Closed,
        }
    }
    /// Moves each time that a subscription change starts or ends: what a session
    /// has, and so whether its end changes the routes, may differ since.
    #[must_use]
    pub fn subscription_changes_counted(&self) -> u64 {
        self.pubsub.changes.counted
    }
    /// Something that the owner was not given waits for the end of the changes
    /// in flight, and for nothing else: no other joins them.
    pub fn close_changes(&mut self) {
        self.pubsub.changes.close();
    }
}

/// `Owner::changes_in_flight`.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ChangesInFlight {
    None,
    /// Others may join them.
    Open,
    /// Something waits for their end.
    Closed,
}
