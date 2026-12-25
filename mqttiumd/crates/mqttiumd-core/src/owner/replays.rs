//! The replays of retained messages that come in pages.
//!
//! The store keeps each replay and how far it has come. The owner keeps which
//! filters of each session are replayed, to ask for their pages: those of the
//! lowest cut-off first, for a read of the stored work shows nothing beyond it.

use super::*;
use crate::contract::pubsub::GrantedSubscriptionChange;
use crate::contract::receipts::ReceiptClass;
use crate::contract::replay_page::{self, PAGE_SIZE, ReplayPage};
use alloc::vec::Vec;
use core::convert::Infallible;

/// The next page is asked when fewer copies than this are left to send.
const COPIES_AHEAD: usize = 32;

/// The replay of one filter of a session. In the order in which they are
/// served.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
struct Replay {
    /// The revision of the SUBSCRIBE that started it.
    cutoff: Revision,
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
    /// cannot be one that the owner has still to read: a SUBSCRIBE stores no
    /// copy itself while a replay is under way, and a session has one change of
    /// its subscriptions with the store at a time.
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

/// With delivery shards, the owner that asks for the pages of a session does
/// not know how many copies it has left to send: its shard does. The
/// permission to ask for one page, the room, passes between them. It is with
/// the owner that asks, unless this says where else.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Room {
    /// The shard is still to be told to give it back, when it has at most
    /// `most_left` copies.
    ToRequest { most_left: usize },
    /// The shard was told.
    Requested,
    /// On the shard: to give back, when it has at most `most_left` copies.
    Held { most_left: usize },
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
    /// Where the room of a session is, if not with the owner that asks.
    rooms: BTreeMap<SessionId, Room>,
}

impl Replays {
    pub(super) fn holds(&self, session: SessionId, filter: &SharedBytes) -> bool {
        self.of(session).any(|replay| replay.filter == *filter)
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
        self.rooms.remove(&session);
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
        replays.under_way.insert(Replay { cutoff, filter });
        // The live messages wait for its copies.
        self.hold_qos0(session, true);
        // Copies of a replay before it may be left, also from before a restart.
        self.lend_replay_room(session);
    }

    /// A replay that was under way before a restart.
    pub(super) fn recover_replay(
        &mut self,
        session: SessionId,
        filter: SharedBytes,
        cutoff: Revision,
    ) {
        // The facts give the filter twice: the replay shares that of its route.
        let route = (session, filter);
        let held = self.route_by_key.get_key_value(&route);
        let filter = held.map_or(&route.1, |((_, filter), _)| filter).clone();
        self.open_replay(session, filter, cutoff);
    }

    /// With shards, the one of `session` may have copies to send before the
    /// next page is asked: it gets the room, if there is a replay to go on
    /// with. While a page has no answer, nothing is lent: its answer does it,
    /// whatever it is.
    fn lend_replay_room(&mut self, session: SessionId) {
        if !self.delegated_deliveries || self.replays.pages.contains_key(&session) {
            return;
        }
        if let Some(replays) = self.replays.sessions.get(&session) {
            let (_, most_left) = replays.next_page();
            let room = Room::ToRequest { most_left };
            self.replays.rooms.entry(session).or_insert(room);
        }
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

    /// The most messages to ask for in the next page of a replay of `session`,
    /// if it is time to ask for it: the page before is answered, few copies are
    /// left to send, or the shard has said so, and there is a receipt for it.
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
        let due = if self.delegated_deliveries {
            !self.replays.rooms.contains_key(&session)
        } else {
            self.few_copies_left(session, most_left)
        };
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

    /// On a shard: whether the room of `session` is to be given back now.
    #[must_use]
    pub fn replay_room_due(&self, session: SessionId) -> bool {
        match self.replays.rooms.get(&session) {
            Some(Room::Held { most_left }) => self.few_copies_left(session, *most_left),
            _ => false,
        }
    }

    /// Whether the next step for the replays of `session` can be taken: its
    /// page asked, or, on a shard, its room given back.
    pub(super) fn replay_step_due(&self, session: SessionId) -> bool {
        self.replay_page_due(session).is_some() || self.replay_room_due(session)
    }

    /// How many copies the shard of `session` may have left when it gives back
    /// the room of the next page, if it is to be told so: once for each page
    /// that was served, or refused by a full store. For its connection, after
    /// the SUBACK of the last SUBSCRIBE; the shard is told at the same time to
    /// read the stored work from the start.
    pub fn take_replay_room_request(&mut self, session: SessionId) -> Option<usize> {
        let room = self.replays.rooms.get_mut(&session)?;
        let Room::ToRequest { most_left } = *room else {
            return None;
        };
        *room = Room::Requested;
        Some(most_left)
    }

    /// The shard of `session` has given back the room that it was told of: the
    /// session may have work.
    pub fn replay_room_given(&mut self, session: SessionId) {
        if self.replays.rooms.get(&session) == Some(&Room::Requested) {
            self.replays.rooms.remove(&session);
        }
    }

    /// On a shard: the owner that asks for the pages of `session` waits until
    /// at most `most_left` copies are left. The session may be detached: the
    /// room stays, for its next connection.
    pub fn shard_request_replay_room(&mut self, session: SessionId, most_left: usize) {
        let room = Room::Held { most_left };
        self.replays.rooms.insert(session, room);
    }

    /// `replay_room_due`, said once.
    pub fn shard_take_replay_room(&mut self, session: SessionId) -> bool {
        let due = self.replay_room_due(session);
        if due {
            self.replays.rooms.remove(&session);
        }
        due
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
        self.lend_replay_room(session);
        // Its copies, or the messages that its end shows, may stand before
        // what the session has read.
        if stored || ended {
            self.read_from_the_start(session);
        }
        // It has work, or its shard is to be told of the room.
        if self.replays.rooms.contains_key(&session) || !self.session_provably_idle_work(session) {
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
impl Replays {
    pub(super) fn has_no_room(&self) -> bool {
        self.rooms.is_empty()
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
