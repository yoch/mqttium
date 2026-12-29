//! The replays of retained messages that come in pages.
//!
//! The store keeps each replay and how far it has come. The owner keeps those
//! that each session has, to ask for their pages: those of the lowest cut-off
//! first, for a read of the stored work shows nothing beyond it.

use super::*;
use crate::contract::outcome::OpenedReplays;
use crate::contract::pubsub::GrantedSubscriptionChange;
use crate::contract::receipts::ReceiptClass;
use crate::contract::replay_page::{self, PAGE_SIZE, ReplayPage};
use alloc::vec::Vec;
use core::convert::Infallible;

/// The next page is asked when fewer copies than this are left to send.
const COPIES_AHEAD: usize = 32;

/// A replay of a filter of a session: each SUBSCRIBE has its own. In the order in
/// which they are served.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Replay {
    /// The revision of the SUBSCRIBE that opened it, and its place there.
    cutoff: Revision,
    change: u8,
    filter: SharedBytes,
}

/// The replays of a session.
#[derive(Debug, Default)]
struct SessionReplays {
    under_way: BTreeSet<Replay>,
    /// How many more copies to ask for one by one. The store refused a page
    /// for want of room: it always takes one copy of a session that has none,
    /// but no more while it is full.
    one_by_one: u16,
    /// It refused even one copy: it has another that has expired, which the
    /// owner has let go. Nothing is asked before the store has removed it. It
    /// cannot be one that the owner has still to read: only the pages store any.
    expired_copy: bool,
}

impl SessionReplays {
    /// The most messages to ask for in the next page, and the most copies that
    /// may be left to send when it is asked.
    fn next_page(&self) -> (u16, usize) {
        if self.one_by_one > 0 {
            (1, 0)
        } else {
            (PAGE_SIZE, COPIES_AHEAD - 1)
        }
    }
}

/// A page asked of the store, whose outcome is not known.
#[derive(Debug)]
pub(super) struct Page {
    session: SessionId,
    session_revision: Revision,
    replay: Replay,
    limit: u16,
    /// The store has removed an expired message of the session since the page
    /// was asked: its refusal may be older than that.
    expired_removed: bool,
    pub(super) in_flight: InFlight,
}

/// What has become of a page.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum PageOutcome {
    /// It holds `messages`, the last ones of its replay if `exhausted`.
    Served { messages: u32, exhausted: bool },
    /// The store has no such replay any more.
    ReplayOver,
    /// The store has no room for its copies.
    StoreFull,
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
    sessions: BTreeMap<SessionId, SessionReplays>,
    /// The page asked for each session: one at most, which stays until its
    /// outcome is known, even if the replay or the session ends before.
    pages: BTreeMap<SessionId, Page>,
    /// The sessions of these pages, by their operation, and by the deadline at
    /// which their outcome is asked again.
    asked: BTreeMap<OperationId, SessionId>,
    waiting: BTreeMap<DeadlineToken, SessionId>,
}

impl Replays {
    pub(super) fn holds(&self, session: SessionId, cutoff: Revision, change: u8) -> bool {
        (self.of(session)).any(|replay| (replay.cutoff, replay.change) == (cutoff, change))
    }

    fn of(&self, session: SessionId) -> impl Iterator<Item = &Replay> {
        let session = self.sessions.get(&session).into_iter();
        session.flat_map(|replays| &replays.under_way)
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

    fn open_replay(&mut self, session: SessionId, replay: Replay) {
        let replays = self.replays.sessions.entry(session).or_default();
        replays.under_way.insert(replay);
        // The live messages wait for its copies.
        self.hold_qos0(session, true);
        // Copies of a replay before it may be left, also from before a restart.
    }

    /// A replay that was under way before a restart.
    pub(super) fn recover_replay(
        &mut self,
        session: SessionId,
        filter: SharedBytes,
        (cutoff, change): (Revision, u8),
    ) {
        // The facts give the filter twice: the replay shares that of its route.
        let route = (session, filter);
        let held = self.route_by_key.get_key_value(&route);
        let filter = held.map_or(&route.1, |((_, filter), _)| filter).clone();
        let replay = Replay {
            cutoff,
            change,
            filter,
        };
        self.open_replay(session, replay);
    }

    /// Ends the replays of `session` that `ended` names, if there are any. The
    /// store keeps no more the topic where each had come.
    fn end_replay(&mut self, session: SessionId, ended: impl Fn(&Replay) -> bool) {
        if let Some(replays) = self.replays.sessions.get_mut(&session) {
            replays.under_way.retain(|replay| !ended(replay));
            if replays.under_way.is_empty() {
                self.replays.sessions.remove(&session);
                // Its last copies are stored. A read begun from now on shows them.
                self.hold_qos0(session, true);
            }
            self.will_stored_released();
        }
    }

    /// Whether `changes`, their routes not applied yet, may have opened these
    /// replays: each is owed the retained messages of its filter.
    pub(super) fn may_open(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
        opened: OpenedReplays,
    ) -> bool {
        let owed = self.replayed(session, changes);
        let mut places = (0..u8::BITS as usize).filter(|at| opened.changes & 1 << at != 0);
        opened.changes != 0 && places.all(|at| matches!(owed.get(at), Some(Some(_))))
    }

    /// `replay_page::replays`, for the routes the owner holds.
    pub(super) fn replayed(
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
    /// owner has not applied yet, and `opened` these replays. A subscription that
    /// goes takes its own with it; one that is made again leaves those before.
    pub(super) fn replays_changed(
        &mut self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
        opened: Option<OpenedReplays>,
    ) {
        for (at, change) in (0u8..).zip(changes) {
            if change.granted.is_none() {
                self.end_replay(session, |replay| replay.filter == change.topic);
            } else if let Some(opened) = opened
                && opened.changes & 1 << at != 0
            {
                let replay = Replay {
                    cutoff: opened.cutoff,
                    change: at,
                    filter: change.topic.clone(),
                };
                self.open_replay(session, replay);
            }
        }
    }

    /// The most messages to ask for in the next page of a replay of `session`,
    /// if it is time to ask for it: the page before is answered, few copies are
    /// left to send, and there is a receipt for it.
    /// Without one the session goes on with the rest of its work, and a
    /// collection names it (`wake_replays`).
    pub(super) fn replay_page_due(&self, session: SessionId) -> Option<u16> {
        let replays = self.replays.sessions.get(&session)?;
        self.settled_connection(session)?;
        if replays.expired_copy
            || self.message_now.is_none()
            || self.replays.pages.contains_key(&session)
            || self.session_is_changing(session)
            || self.receipts.free(ReceiptClass::Business) == 0
        {
            return None;
        }
        let (limit, most_left) = replays.next_page();
        let due = self.few_copies_left(session, most_left);
        due.then_some(limit)
    }

    /// Whether `session` is connected, all that the store shows of it is read,
    /// and at most `most_left` copies of retained messages are left to send.
    fn few_copies_left(&self, session: SessionId, most_left: usize) -> bool {
        let pubsub = &self.pubsub;
        self.settled_connection(session)
            .is_some_and(|generation| !pubsub.connections.discovery_unfinished(generation))
            && !(pubsub.deliveries).has_more_copies_than(most_left, session)
    }

    pub(super) fn replay_step_due(&self, session: SessionId) -> bool {
        self.replay_page_due(session).is_some()
    }
    /// The store has removed a message of `session` that had expired, which the
    /// owner may have let go long before.
    pub(super) fn expired_removed(&mut self, session: SessionId) {
        if let Some(page) = self.replays.pages.get_mut(&session) {
            page.expired_removed = true;
        }
        let Some(replays) = self.replays.sessions.get_mut(&session) else {
            return;
        };
        if core::mem::take(&mut replays.expired_copy) && self.replay_page_due(session).is_some() {
            self.push_ready_target_once(session);
        }
    }

    /// Something that every replay may have waited for has come: names each
    /// session that has a page to ask for. First in its step to name any.
    pub(super) fn wake_replays(&mut self) {
        let sessions = self.replays.sessions.keys().copied();
        let due: Vec<SessionId> = sessions
            .filter(|session| self.replay_page_due(*session).is_some())
            .collect();
        for session in due {
            self.push_inline_ready_target(session);
        }
    }

    /// Asks for the next page of the replay to serve first, if it is time.
    pub(super) fn plan_replay_page(
        &self,
        session: SessionId,
        draft: &mut Draft,
    ) -> Result<Option<Page>, Stop> {
        let Some(limit) = self.replay_page_due(session) else {
            return Ok(None);
        };
        let replay = self.replays.of(session).next().ok_or(IMPOSSIBLE)?.clone();
        let &index = self.session_by_id.get(&session).ok_or(IMPOSSIBLE)?;
        let session_revision = self.sessions.as_slice()[index].revision;
        let operation = self.operation(draft)?;
        let recipe = Recipe::ReplayPage(ReplayPage {
            operation,
            session,
            session_revision,
            cutoff: replay.cutoff,
            change: replay.change,
            first_publication: self.reserve_publications(u64::from(limit), draft)?,
            limit,
            observed: self.message_now.ok_or(IMPOSSIBLE)?,
        });
        Ok(Some(Page {
            session,
            session_revision,
            replay,
            limit,
            expired_removed: false,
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
            RejectReason::Fenced | RejectReason::CapacityExceeded(Resource::ReceiptSlots) => {
                Ok(PageOutcome::NotServed)
            }
            RejectReason::CapacityExceeded(_) => Ok(PageOutcome::StoreFull),
            _ => Err(IMPOSSIBLE),
        }
    }

    /// The outcome of the page that `operation` asked for is known. Its replay
    /// may have ended meanwhile: the answer says nothing of the others.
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
            PageOutcome::StoreFull | PageOutcome::NotServed => (false, false),
        };
        if let Some(replays) = self.replays.sessions.get_mut(&session) {
            replays.one_by_one = match outcome {
                PageOutcome::StoreFull => PAGE_SIZE,
                _ if page.limit == 1 && stored => replays.one_by_one.saturating_sub(1),
                _ => replays.one_by_one,
            };
            replays.expired_copy =
                outcome == PageOutcome::StoreFull && page.limit == 1 && !page.expired_removed;
        }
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
