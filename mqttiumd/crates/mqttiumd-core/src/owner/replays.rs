//! The replays of retained messages that come in pages.
//!
//! The store keeps each replay and how far it has come. The owner keeps which
//! filters of each session are replayed, to ask for their pages: those of the
//! lowest cut-off first, for a read of the stored work shows nothing beyond it.

use super::*;
use crate::contract::pubsub::GrantedSubscriptionChange;
use crate::contract::replay_page;
use alloc::vec::Vec;
use core::convert::Infallible;

/// The replay of one filter of a session. In the order in which they are
/// served.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Replay {
    /// The revision of the SUBSCRIBE that started it.
    cutoff: Revision,
    filter: SharedBytes,
}

/// The replays under way.
#[derive(Debug, Default)]
pub(super) struct Replays {
    /// Those of each session that has one.
    sessions: BTreeMap<SessionId, BTreeSet<Replay>>,
}

impl Replays {
    pub(super) fn holds(&self, session: SessionId, filter: &SharedBytes) -> bool {
        self.of(session).any(|replay| replay.filter == *filter)
    }

    fn of(&self, session: SessionId) -> impl Iterator<Item = &Replay> {
        self.sessions.get(&session).into_iter().flatten()
    }

    /// The session has ended.
    pub(super) fn forget(&mut self, session: SessionId) {
        self.sessions.remove(&session);
    }
}

impl Owner {
    /// Whether a replay of `session` is under way: from the answer that starts
    /// it to the one that ends the last, whether the session is connected or
    /// not. Its copies go before every message committed since.
    pub(super) fn replaying(&self, session: SessionId) -> bool {
        self.replays.sessions.contains_key(&session)
    }

    pub(super) fn open_replay(
        &mut self,
        session: SessionId,
        filter: SharedBytes,
        cutoff: Revision,
    ) {
        let replays = self.replays.sessions.entry(session).or_default();
        replays.insert(Replay { cutoff, filter });
    }

    /// Ends the replays of `session` that `ended` names, if there are any.
    fn end_replay(&mut self, session: SessionId, ended: impl Fn(&Replay) -> bool) {
        if let Some(replays) = self.replays.sessions.get_mut(&session) {
            replays.retain(|replay| !ended(replay));
            if replays.is_empty() {
                self.replays.sessions.remove(&session);
            }
        }
    }

    /// Whether one of `changes`, their routes not applied yet, is owed the
    /// retained messages of its filter.
    pub(super) fn owes_replay(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
    ) -> bool {
        self.replayed(session, changes).iter().any(Option::is_some)
    }

    /// `replay_page::replays`, for the routes the owner holds.
    fn replayed(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
    ) -> Vec<Option<Qos>> {
        let Ok(replays) = replay_page::replays(changes, |filter| {
            let key = (session, filter.clone());
            Ok::<_, Infallible>(self.route_by_key.contains_key(&key))
        });
        replays
    }

    /// The store has committed `changes` to the routes of `session`, which the
    /// owner has not applied yet. The replays they start come in pages, from
    /// `cutoff`; without one, the commit has served them whole.
    pub(super) fn replays_changed(
        &mut self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
        cutoff: Option<Revision>,
    ) {
        if cutoff.is_none() && !self.replaying(session) {
            return;
        }
        let replayed = self.replayed(session, changes);
        for (change, replayed) in changes.iter().zip(replayed) {
            if replayed.is_some() || change.granted.is_none() {
                self.end_replay(session, |replay| replay.filter == change.topic);
            }
            if let (Some(_), Some(cutoff)) = (replayed, cutoff) {
                self.open_replay(session, change.topic.clone(), cutoff);
            }
        }
    }
}

#[cfg(test)]
impl Owner {
    /// The cut-off and the filter of each replay of `session`.
    pub(super) fn replays_of(&self, session: SessionId) -> Vec<(u64, SharedBytes)> {
        let replays = self.replays.of(session);
        replays
            .map(|replay| (replay.cutoff.get(), replay.filter.clone()))
            .collect()
    }
}
