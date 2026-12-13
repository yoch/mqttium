//! The order of the ends of sessions (record 0069, section 3, parked
//! opens). Closes and expiries take turns while both wait: one bit says
//! which lane is offered first next, so that a close waits for at most one
//! expiry and an expiry for at most one close. Within the closing lane the
//! closes keep their arrival order, a stamp from the counter that numbers
//! the CONNECTs, except that a close intent a waiting CONNECT depends on
//! borrows that CONNECT's number while it waits and goes ahead of the
//! closes stamped after it; the borrowed number goes with the CONNECT.
//! The sessions with an end queued among the closing inputs are counted,
//! so that whether an end waits, and whether a session has one queued, is
//! read without a walk of the lane.

use mqttiumd_contract::effects::Input;
use mqttiumd_contract::ids::{ConnectionGeneration, SessionId};
use std::collections::{BTreeMap, BTreeSet};

/// The session a close, Will end or detachment of the closing lane ends.
pub(super) fn ended_session(input: &Input) -> Option<SessionId> {
    match input {
        Input::EndSession { connection, .. }
        | Input::EndSessionWill { connection, .. }
        | Input::DetachSession { connection, .. } => Some(connection.session),
        _ => None,
    }
}

/// The connection a closing input names.
pub(super) fn closing_connection(input: &Input) -> Option<ConnectionGeneration> {
    match input {
        Input::ConnectionClosed { connection } => Some(*connection),
        Input::EndSession { connection, .. }
        | Input::EndSessionWill { connection, .. }
        | Input::DetachSession { connection, .. } => Some(connection.generation),
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct EndOrder {
    /// The stamp of each close queued, by its connection.
    stamps: BTreeMap<ConnectionGeneration, u64>,
    /// The number of the oldest CONNECT waiting for each queued close
    /// intent, rebuilt at each pass.
    borrowed: BTreeMap<ConnectionGeneration, u64>,
    /// The close intents already moved ahead for their CONNECT.
    promoted: BTreeSet<ConnectionGeneration>,
    /// The sessions with an end queued among the closing inputs, and how
    /// many each has.
    queued: BTreeMap<SessionId, u32>,
    /// The ends queued among the closing inputs.
    queued_ends: usize,
    /// The closing lane is offered first at the next choice between the
    /// two lanes.
    closing_next: bool,
}

impl EndOrder {
    /// Records the stamp of a closing input, unless its connection has one.
    pub(super) fn stamp(&mut self, input: &Input, next: impl FnOnce() -> u64) {
        if let Some(connection) = closing_connection(input) {
            self.stamps.entry(connection).or_insert_with(next);
        }
    }

    /// The stamp a close is taken by among the closes: its own, or the
    /// number it borrowed if older. One queued by a path that stamped
    /// nothing counts as the oldest.
    pub(super) fn effective(&self, input: &Input) -> u64 {
        let Some(connection) = closing_connection(input) else {
            return 0;
        };
        let own = self.stamps.get(&connection).copied().unwrap_or(0);
        self.borrowed
            .get(&connection)
            .map_or(own, |number| own.min(*number))
    }

    /// The numbers borrowed for this pass. The close intents no longer
    /// borrowing are forgotten as moved.
    pub(super) fn set_borrowed(&mut self, borrowed: BTreeMap<ConnectionGeneration, u64>) {
        self.promoted
            .retain(|connection| borrowed.contains_key(connection));
        self.borrowed = borrowed;
    }

    /// The numbers borrowed, by the connection whose close intent waits.
    pub(super) fn borrowed(&self) -> &BTreeMap<ConnectionGeneration, u64> {
        &self.borrowed
    }

    /// Whether the close intent of `connection` was moved ahead already.
    pub(super) fn promoted(&self, connection: ConnectionGeneration) -> bool {
        self.promoted.contains(&connection)
    }

    /// Records that the close intent of `connection` was moved ahead.
    pub(super) fn mark_promoted(&mut self, connection: ConnectionGeneration) {
        self.promoted.insert(connection);
    }

    /// An input enters the closing lane (`entered`) or leaves it.
    pub(super) fn count(&mut self, input: &Input, entered: bool) {
        let Some(session) = ended_session(input) else {
            return;
        };
        if entered {
            *self.queued.entry(session).or_default() += 1;
            self.queued_ends += 1;
        } else if let Some(count) = self.queued.get_mut(&session) {
            *count -= 1;
            if *count == 0 {
                self.queued.remove(&session);
            }
            self.queued_ends -= 1;
        }
    }

    /// The closing lane emptied.
    pub(super) fn cleared(&mut self) {
        self.queued.clear();
        self.queued_ends = 0;
    }

    /// Whether an end of `session` is queued among the closing inputs.
    #[inline]
    pub(super) fn ends_queued_for(&self, session: SessionId) -> bool {
        self.queued.contains_key(&session)
    }

    /// Whether an end is queued among the closing inputs.
    #[inline]
    pub(super) fn ends_queued(&self) -> bool {
        self.queued_ends != 0
    }

    /// Whether the closing lane is offered first at this choice between
    /// the two lanes; the next choice offers the other first.
    pub(super) fn closing_first(&mut self) -> bool {
        let closing = self.closing_next;
        self.closing_next = !closing;
        closing
    }

    /// Whether the stamps outgrow the `queued` closes: then `prune`.
    #[inline]
    pub(super) fn needs_prune(&self, queued: usize) -> bool {
        self.stamps.len() > 2 * queued + 64
    }

    /// Forgets the stamps of the closes no longer queued.
    pub(super) fn prune(&mut self, still: impl Fn(&ConnectionGeneration) -> bool) {
        self.stamps.retain(|connection, _| still(connection));
    }

    /// The count of queued ends agrees with the lane (test builds).
    #[cfg(test)]
    pub(super) fn counts_agree<'a>(&self, lane: impl Iterator<Item = &'a Input>) -> bool {
        let mut expected: BTreeMap<SessionId, u32> = BTreeMap::new();
        let mut ends = 0;
        for input in lane {
            if let Some(session) = ended_session(input) {
                *expected.entry(session).or_default() += 1;
                ends += 1;
            }
        }
        expected == self.queued && ends == self.queued_ends
    }
}
