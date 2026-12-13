//! One arrival order for the ends of sessions (record 0069, section 3,
//! parked opens): the closes, Will ends and detachments among the closing
//! inputs and the expiries carry a stamp taken from the counter that
//! numbers the CONNECTs, and the two lanes are taken in that order. A
//! close or detachment that a waiting CONNECT depends on (its predecessor's
//! close intent, queued) borrows that CONNECT's number while the CONNECT
//! waits, so that no younger end overtakes it; the borrowed number goes
//! with the CONNECT.

use mqttiumd_contract::effects::Input;
use mqttiumd_contract::ids::{ConnectionGeneration, SessionId};
use std::collections::BTreeMap;

/// What an end's stamp is kept by: the connection a closing input names,
/// or the session an expiry names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum EndKey {
    Close(ConnectionGeneration),
    Expire(SessionId),
}

impl EndKey {
    /// The key of a closing input or an expiry.
    pub(super) fn of(input: &Input) -> Option<Self> {
        match input {
            Input::ConnectionClosed { connection } => Some(Self::Close(*connection)),
            Input::EndSession { connection, .. }
            | Input::EndSessionWill { connection, .. }
            | Input::DetachSession { connection, .. } => Some(Self::Close(connection.generation)),
            Input::ExpireSession { guard, .. } => Some(Self::Expire(guard.session)),
            _ => None,
        }
    }
}

#[derive(Default)]
pub(super) struct EndOrder {
    /// The stamp of each end queued, by its key.
    stamps: BTreeMap<EndKey, u64>,
    /// The number of the oldest CONNECT waiting for each queued close
    /// intent, rebuilt at each pass.
    borrowed: BTreeMap<ConnectionGeneration, u64>,
}

impl EndOrder {
    /// Records the stamp of `input`'s end, unless its key has one.
    pub(super) fn stamp(&mut self, input: &Input, next: impl FnOnce() -> u64) {
        if let Some(key) = EndKey::of(input) {
            self.stamps.entry(key).or_insert_with(next);
        }
    }

    /// The stamp an end is taken by: its own, or the number it borrowed
    /// if older. An end queued by a path that stamped nothing counts as
    /// the oldest, as the lanes took it before.
    pub(super) fn effective(&self, input: &Input) -> u64 {
        let Some(key) = EndKey::of(input) else {
            return 0;
        };
        let own = self.stamps.get(&key).copied().unwrap_or(0);
        match key {
            EndKey::Close(generation) => self
                .borrowed
                .get(&generation)
                .map_or(own, |number| own.min(*number)),
            EndKey::Expire(_) => own,
        }
    }

    /// The numbers borrowed for this pass, from the CONNECTs that wait for
    /// a queued close intent.
    pub(super) fn set_borrowed(&mut self, borrowed: BTreeMap<ConnectionGeneration, u64>) {
        self.borrowed = borrowed;
    }

    /// The numbers borrowed, by the connection whose close intent waits.
    pub(super) fn borrowed(&self) -> &BTreeMap<ConnectionGeneration, u64> {
        &self.borrowed
    }

    /// Whether the stamps outgrow the `queued` ends: then `prune`.
    #[inline]
    pub(super) fn needs_prune(&self, queued: usize) -> bool {
        self.stamps.len() > 2 * queued + 64
    }

    /// Forgets the stamps of the ends no longer queued: the map stays
    /// proportional to the lanes.
    pub(super) fn prune(&mut self, still: impl Fn(&EndKey) -> bool) {
        self.stamps.retain(|key, _| still(key));
    }
}
