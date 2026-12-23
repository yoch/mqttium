//! The replays of retained messages that come in pages.
//!
//! The store keeps each replay and how far it has come. The owner keeps which
//! filters of each session are replayed, to ask for their pages: those of the
//! lowest cut-off first, for a read of the stored work shows nothing beyond it.

use super::*;
use crate::contract::pubsub::GrantedSubscriptionChange;
use crate::contract::replay_page::{self, PAGE_SIZE, ReplayPage};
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

/// A page asked of the store, whose outcome is not known.
#[derive(Debug)]
pub(super) struct Page {
    session: SessionId,
    session_revision: Revision,
    replay: Replay,
    limit: u16,
    pub(super) in_flight: InFlight,
}

/// What has become of a page.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum PageOutcome {
    /// It holds `messages`, the last ones of its replay if `exhausted`.
    Served { messages: u32, exhausted: bool },
    /// The store has no such replay any more.
    ReplayOver,
    /// Nothing was done: the page is still to be served.
    NotServed,
}

impl Page {
    /// None if `facts` are those of something else.
    pub(super) fn served(&self, facts: CommitFacts) -> Option<PageOutcome> {
        match facts {
            CommitFacts::ReplayPageServed {
                session,
                served,
                replayed,
                exhausted,
            } if session == self.session
                && served <= u32::from(self.limit)
                && replayed <= served =>
            {
                Some(PageOutcome::Served {
                    messages: served,
                    exhausted,
                })
            }
            _ => None,
        }
    }
}

/// The replays under way.
#[derive(Debug, Default)]
pub(super) struct Replays {
    /// Those of each session that has one.
    sessions: BTreeMap<SessionId, BTreeSet<Replay>>,
    /// The page asked for each session: one at most, which stays until its
    /// outcome is known, even if the replay or the session ends before.
    pages: BTreeMap<SessionId, Page>,
    /// The sessions of these pages, by their operation, and by the deadline at
    /// which their outcome is asked again.
    asked: BTreeMap<OperationId, SessionId>,
    waiting: BTreeMap<DeadlineToken, SessionId>,
}

impl Replays {
    pub(super) fn holds(&self, session: SessionId, filter: &SharedBytes) -> bool {
        self.of(session).any(|replay| replay.filter == *filter)
    }

    fn of(&self, session: SessionId) -> impl Iterator<Item = &Replay> {
        self.sessions.get(&session).into_iter().flatten()
    }

    pub(super) fn page(&self, operation: OperationId) -> Option<&Page> {
        self.pages.get(self.asked.get(&operation)?)
    }

    /// The page whose outcome is asked again at the deadline `token`.
    pub(super) fn waiting_for(&self, token: DeadlineToken) -> Option<&Page> {
        self.pages.get(self.waiting.get(&token)?)
    }

    pub(super) fn put_page(&mut self, page: Page) {
        self.asked.insert(page.in_flight.operation, page.session);
        if let Some(token) = page.in_flight.deadline() {
            self.waiting.insert(token, page.session);
        }
        self.pages.insert(page.session, page);
    }

    pub(super) fn take_page(&mut self, operation: OperationId) -> Option<Page> {
        let page = self.pages.remove(&self.asked.remove(&operation)?)?;
        if let Some(token) = page.in_flight.deadline() {
            self.waiting.remove(&token);
        }
        Some(page)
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

    /// Whether to ask now for the next page of a replay of `session`. Its
    /// copies stand before every message committed since the replay started,
    /// so nothing else is worth reading first; those of the page before have
    /// been read.
    pub(super) fn replay_page_due(&self, session: SessionId) -> bool {
        self.replaying(session)
            && !self.replays.pages.contains_key(&session)
            && self.message_now.is_some()
            && self
                .settled_connection(session)
                .is_some_and(|generation| !self.pubsub.connections.discovery_unfinished(generation))
            && !self.session_is_changing(session)
    }

    /// Asks for the next page of the replay to serve first, if it is time.
    pub(super) fn plan_replay_page(
        &self,
        session: SessionId,
        draft: &mut Draft,
    ) -> Result<Option<Page>, Stop> {
        if !self.replay_page_due(session) {
            return Ok(None);
        }
        let replay = self.replays.of(session).next().ok_or(IMPOSSIBLE)?.clone();
        let &index = self.session_by_id.get(&session).ok_or(IMPOSSIBLE)?;
        let session_revision = self.sessions.as_slice()[index].revision;
        let operation = self.operation(draft)?;
        let limit = PAGE_SIZE;
        let recipe = Recipe::ReplayPage(ReplayPage {
            operation,
            session,
            session_revision,
            filter: replay.filter.clone(),
            expected_cutoff_rev: replay.cutoff,
            first_publication: self.reserve_publications(u64::from(limit), draft)?,
            limit,
            observed: self.message_now.ok_or(IMPOSSIBLE)?,
        });
        Ok(Some(Page {
            session,
            session_revision,
            replay,
            limit,
            in_flight: self.plan_submission(operation, recipe, None, draft)?,
        }))
    }

    /// What it means that the store refused `page`: that its replay is over
    /// there, or that the revision of the session has changed since the page
    /// was asked, which the owner may still have to learn.
    pub(super) fn replay_page_refused(
        &self,
        page: &Page,
        reason: RejectReason,
    ) -> Result<PageOutcome, Stop> {
        match reason {
            RejectReason::PreconditionFailed => {
                let unchanged = !self.session_is_changing(page.session)
                    && self.session_by_id.get(&page.session).is_some_and(|&index| {
                        self.sessions.as_slice()[index].revision == page.session_revision
                    });
                Ok(if unchanged {
                    PageOutcome::ReplayOver
                } else {
                    PageOutcome::NotServed
                })
            }
            RejectReason::CapacityExceeded(_) | RejectReason::Fenced => Ok(PageOutcome::NotServed),
            _ => Err(IMPOSSIBLE),
        }
    }

    /// The outcome of the page that `operation` asked for is known. Its replay
    /// may have ended or started again meanwhile: the answer says nothing of
    /// the one that has another cut-off.
    pub(super) fn replay_page_done(
        &mut self,
        operation: OperationId,
        outcome: PageOutcome,
    ) -> Result<(), CoreFault> {
        let page = (self.replays.take_page(operation)).ok_or(CoreFault::StalePlan)?;
        let session = page.session;
        let (stored, ended) = match outcome {
            PageOutcome::Served {
                messages,
                exhausted,
            } => (messages > 0, exhausted),
            PageOutcome::ReplayOver => (false, true),
            PageOutcome::NotServed => (false, false),
        };
        if ended {
            self.end_replay(session, |replay| *replay == page.replay);
        }
        // Its copies, or the messages that its end shows, may stand before
        // what the session has read.
        if stored || ended {
            self.read_from_the_start(session);
        }
        if !self.session_provably_idle_work(session) {
            self.push_ready_target_once(session);
        }
        Ok(())
    }

    /// The pages without an outcome of sessions that have ended.
    pub(super) fn retired_replay_pages(&self) -> usize {
        let sessions = self.replays.pages.keys();
        sessions
            .filter(|session| !self.session_by_id.contains_key(session))
            .count()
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
