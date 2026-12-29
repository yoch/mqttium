//! The one queue of the waiting lifecycle operations of the runtime, and
//! the choice over it (`LifecycleQueue::plan`): the set-forming rules of
//! `super::plan`, walked over the real containers.
//!
//! Every waiting operation lives in exactly one container:
//!
//! - `opens`: session opens, by the arrival of their CONNECT;
//! - `closes`: settled close, Will end and detach intents, by their
//!   arrival key, which takes the number of an earlier CONNECT of their
//!   client waiting for them (a close goes before an open of one key);
//! - `unsettled`: the same intents while their generation's close
//!   condition does not hold (`Runtime::closes_may_settle`): they are no
//!   candidates, but every younger operation sharing their client, session
//!   or connection waits behind them;
//! - `expiries`: due session expiries, by the order they fell due;
//! - `parked`: opens and expiries of a session whose close waits (settled
//!   or not), out of every scanned container, back at their own key when
//!   the last such close leaves;
//! - `planned`: the set the last plan admitted, stepped member by member
//!   before one dispatch; a member stays waiting, for every index, until
//!   the owner accepts it (`member_applied`) or refuses it
//!   (`member_refused`, which puts it and the members behind it back).
//!
//! A close needing no store work (`Input::ConnectionClosed`) is not a
//! lifecycle operation: it waits in the runtime's closing lane.
//!
//! The kept history between cohorts is `turn` (`super::Turn`): its two bits
//! are written by the runtime at the transitions of the live lifecycle
//! (`on_first`, `on_unplanned_first`, `on_empty`) and here when the
//! background class empties.

use super::{Class, External, Limits, Turn};
use crate::runtime::Input;
use mqttiumd_contract::ids::{ConnectionGeneration, SessionId};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_core::owner::{LifecycleProfile, Owner};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;

/// The key of an interactive operation: the arrival stamp, a close before
/// an open of the same stamp, then the order of insertion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::runtime) struct Key {
    pub(in crate::runtime) stamp: u64,
    /// 0 for a close, 1 for an open.
    pub(in crate::runtime) rank: u8,
    pub(in crate::runtime) seq: u64,
}

const KEY_MIN: Key = Key {
    stamp: 0,
    rank: 0,
    seq: 0,
};

/// Where a waiting operation is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum Place {
    Open(Key),
    Close(Key),
    Unsettled(Key),
    /// A due expiry, by its due sequence.
    Expiry(u64),
}

impl Place {
    fn class(self) -> Class {
        match self {
            Place::Expiry(_) => Class::Background,
            _ => Class::Interactive,
        }
    }
}

/// A waiting operation: its input, and the identities by which it
/// collides with others, fixed when it is queued.
#[derive(Debug)]
pub(in crate::runtime) struct Waiting {
    pub(in crate::runtime) input: Input,
    /// Its client; `None` for an end of a session no longer held, which
    /// collides with nothing by its client.
    pub(in crate::runtime) client: Option<SharedBytes>,
    /// The stored session it acts on, if any.
    pub(in crate::runtime) session: Option<SessionId>,
    /// Its connection; `None` for an expiry.
    pub(in crate::runtime) connection: Option<ConnectionGeneration>,
}

/// The identities of a member being stepped, its input in the step's slot.
#[derive(Clone, Debug)]
struct Identity {
    client: Option<SharedBytes>,
    session: Option<SessionId>,
    connection: Option<ConnectionGeneration>,
}

impl Waiting {
    fn identity(&self) -> Identity {
        Identity {
            client: self.client.clone(),
            session: self.session,
            connection: self.connection,
        }
    }
}

/// A live flight, or an operation the plan under way admitted, as the
/// choice reads it.
#[derive(Clone, Debug)]
struct Sim {
    client: Option<SharedBytes>,
    session: Option<SessionId>,
    connection: Option<ConnectionGeneration>,
    opens: bool,
    creates_session: bool,
    may_fence: bool,
    mutates_routes: bool,
}

impl From<LifecycleProfile> for Sim {
    fn from(p: LifecycleProfile) -> Self {
        Self {
            client: Some(p.client_id),
            session: p.session,
            connection: p.connection,
            opens: p.opens,
            creates_session: p.creates_session,
            may_fence: p.may_fence,
            mutates_routes: p.mutates_routes,
        }
    }
}

/// What the choice reads of a waiting operation now: its needs, from the
/// owner's view of its step (`Owner::lifecycle_profile`), its identities
/// as queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct Needs {
    pub(in crate::runtime) opens: bool,
    pub(in crate::runtime) creates_session: bool,
    pub(in crate::runtime) may_fence: bool,
    pub(in crate::runtime) mutates_routes: bool,
}

/// How far a choice has gone in each line: the last operation that it looked
/// at, and how many it has gone past that are held
/// (`External::holds_route_changes`).
#[derive(Default)]
struct Gone {
    closes: (Option<Key>, usize),
    opens: (Option<Key>, usize),
    expiries: (Option<u64>, usize),
    /// All that it has looked at.
    walked: usize,
}

/// What a choice asks of each operation, whatever it has picked.
struct Asked<'a> {
    owner: &'a Owner,
    now: Option<u64>,
    /// The operations that change the routes are held.
    held: bool,
    fenced: Vec<Option<SessionId>>,
    limits: Limits,
}

/// The needs of `input` judged by `owner` as of `now`: an input the
/// owner would find nothing to act on needs nothing.
pub(in crate::runtime) fn needs_of(owner: &Owner, input: &Input, now: Option<u64>) -> Needs {
    match owner.lifecycle_profile(input, now) {
        Some(p) => Needs {
            opens: p.opens,
            creates_session: p.creates_session,
            may_fence: p.may_fence,
            mutates_routes: p.mutates_routes,
        },
        None => Needs {
            opens: super::super::lane::is_open(input),
            creates_session: false,
            may_fence: false,
            mutates_routes: false,
        },
    }
}

/// What the runtime does with the result of a plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum Planned {
    /// This many operations moved to the planned set.
    Admit(usize),
    Hold,
    Nothing,
}

/// The conditions a plan reads besides the queue and the live set, and
/// everything else whose change can change its result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct Signature {
    pub(in crate::runtime) external: External,
    /// The starts and the ends of subscription changes. Between two plans one
    /// may end and another start: an end may have lost its last subscription.
    pub(in crate::runtime) changes: u64,
    pub(in crate::runtime) live: u64,
    pub(in crate::runtime) mutations: u64,
    pub(in crate::runtime) turn: Turn,
}

#[derive(Default)]
pub(in crate::runtime) struct LifecycleQueue {
    opens: BTreeMap<Key, Waiting>,
    closes: BTreeMap<Key, Waiting>,
    unsettled: BTreeMap<Key, Waiting>,
    expiries: BTreeMap<u64, Waiting>,
    /// The closes, settled or not, waiting for each session.
    blocking: BTreeMap<SessionId, u32>,
    parked: BTreeMap<SessionId, Vec<(Place, Waiting)>>,
    parked_count: usize,
    parked_expiries: usize,
    /// The interactive operations waiting (opens, closes, unsettled
    /// closes, the planned ones until stepped) by client, session and
    /// connection, for "an earlier one shares it".
    by_client: BTreeSet<(SharedBytes, Key)>,
    by_session: BTreeSet<(SessionId, Key)>,
    by_connection: BTreeSet<(ConnectionGeneration, Key)>,
    /// The close waiting for each generation (planned ones included).
    close_of: BTreeMap<ConnectionGeneration, Key>,
    /// The expiries waiting (parked and planned ones included) by
    /// session.
    expiry_of: BTreeSet<(SessionId, u64)>,
    planned: VecDeque<(Place, Waiting)>,
    /// The member taken for its step: where it waited and who it is.
    current: Option<(Place, Identity)>,
    next_seq: u64,
    next_due: u64,
    /// The kept history between cohorts.
    pub(in crate::runtime) turn: Turn,
    /// A member of a planned set was refused: no plan until an answer of
    /// the store or a dispatch (`clear_latch`).
    latched: bool,
    /// The signature of the last plan that held or found nothing: no plan
    /// again until it changes.
    held: Option<Signature>,
    /// Every change of the containers a plan reads.
    mutations: u64,
    /// The operations in the queue, wherever they wait, the member being
    /// stepped included: kept where they enter and leave, so that the step
    /// loop's emptiness test is one read (checked against the containers
    /// in test builds).
    occupied: usize,
    /// The last member of a planned set was taken: the set is dispatched
    /// after its step (`take_set_end`).
    set_ended: bool,
    /// What the last decision that held read of the owner's view of each
    /// waiting operation it looked at (`needs_of`): a hold stands only
    /// while it still reads the same (`held_reads_changed`). A hold or
    /// nothing judged at most one: the one it held on.
    held_reads: Option<(Place, Needs)>,
    /// The waiting operations a plan inspected, the last one, and the
    /// most of any. Tests.
    #[cfg(test)]
    pub(in crate::runtime) walked: (usize, usize),
    /// The walks of the unsettled closes (tests).
    #[cfg(test)]
    pub(in crate::runtime) settle_walks: usize,
    /// Calls into the queue's work that a quiet lifecycle owes nothing
    /// (tests count them).
    #[cfg(test)]
    pub(in crate::runtime) calls: std::cell::Cell<u64>,
}

impl LifecycleQueue {
    /// Nothing waits, nothing planned: one test of the hot path.
    #[inline]
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.occupied == 0
    }

    /// Nothing waits, nothing is planned or being stepped, and no flight
    /// is live (`live`, the owner's count): a step that cannot admit one
    /// has nothing to do here (one test, two loads).
    #[inline]
    pub(in crate::runtime) fn quiet(&self, live: usize) -> bool {
        self.occupied == 0 && live == 0
    }

    /// A call into the queue's work (tests count it).
    #[inline]
    pub(in crate::runtime) fn count_call(&self) {
        #[cfg(test)]
        self.calls.set(self.calls.get() + 1);
    }

    /// Whether a close waits unsettled.
    pub(in crate::runtime) fn has_unsettled(&self) -> bool {
        !self.unsettled.is_empty()
    }

    /// The set's end flag, taken by a disposal that hands it back.
    pub(in crate::runtime) fn set_ended_again(&mut self, ended: bool) {
        self.set_ended |= ended;
    }

    /// Whether the member just stepped was the last of its set (once).
    #[inline]
    pub(in crate::runtime) fn take_set_end(&mut self) -> bool {
        std::mem::take(&mut self.set_ended)
    }

    /// Every waiting operation, planned ones included.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.opens.len()
            + self.closes.len()
            + self.unsettled.len()
            + self.expiries.len()
            + self.parked_count
            + self.planned.len()
    }

    /// The CONNECTs that wait here, those parked behind a session included.
    pub(in crate::runtime) fn opens_waiting(&self) -> usize {
        self.opens.len() + self.parked_count - self.parked_expiries
    }

    /// Whether one of them is not parked, and waits for no earlier operation of
    /// its client that waits too.
    pub(in crate::runtime) fn an_open_can_go(&self) -> bool {
        let mut opens = self.opens.iter();
        opens.any(|(key, w)| !self.earlier_shares(*key, w))
    }

    /// The close intents waiting, settled or not, planned ones included:
    /// they take places of the closing bound.
    pub(in crate::runtime) fn closes_waiting(&self) -> usize {
        self.close_of.len()
    }

    /// The due expiries waiting, parked and planned ones included.
    pub(in crate::runtime) fn expiries_waiting(&self) -> usize {
        self.expiry_of.len()
    }

    /// Whether an expiry is among the members of the planned set, the one
    /// being stepped included.
    pub(in crate::runtime) fn planned_has_background(&self) -> bool {
        self.planned
            .iter()
            .any(|(place, _)| matches!(place, Place::Expiry(_)))
            || matches!(&self.current, Some((Place::Expiry(_), _)))
    }

    /// The members of the planned set not yet taken.
    pub(in crate::runtime) fn planned_len(&self) -> usize {
        self.planned.len()
    }

    /// Whether a close of `generation` waits (or is being stepped).
    pub(in crate::runtime) fn has_close_of(&self, generation: ConnectionGeneration) -> bool {
        self.close_of.contains_key(&generation)
            || matches!(&self.current, Some((Place::Close(_) | Place::Unsettled(_), id)) if id.connection == Some(generation))
    }

    /// Whether `input` waits already: an expiry, a revocation or a close is
    /// queued once.
    /// Looks only among the operations of its session or generation.
    pub(in crate::runtime) fn holds(&self, input: &Input) -> bool {
        let same = |w: &Waiting| w.input == *input;
        let in_place = |place: Place| match place {
            Place::Open(key) => self.opens.get(&key).is_some_and(same),
            Place::Close(key) | Place::Unsettled(key) => {
                self.closes.get(&key).is_some_and(same)
                    || self.unsettled.get(&key).is_some_and(same)
            }
            Place::Expiry(due) => self.expiries.get(&due).is_some_and(same),
        };
        let elsewhere = |place: Place| {
            self.planned.iter().any(|(p, w)| *p == place && same(w))
                || self
                    .parked
                    .values()
                    .flatten()
                    .any(|(p, w)| *p == place && same(w))
        };
        match input {
            Input::ExpireSession { guard, .. } | Input::EndAbsentSession { guard, .. } => self
                .expiry_of
                .range((guard.session, 0)..)
                .take_while(|(s, _)| *s == guard.session)
                .any(|(_, due)| in_place(Place::Expiry(*due)) || elsewhere(Place::Expiry(*due))),
            Input::EndSessionWill { connection, .. }
            | Input::EndSession { connection, .. }
            | Input::DetachSession { connection, .. } => self
                .close_of
                .get(&connection.generation)
                .is_some_and(|key| {
                    in_place(Place::Close(*key))
                        || elsewhere(Place::Close(*key))
                        || elsewhere(Place::Unsettled(*key))
                }),
            _ => false,
        }
    }

    /// Every waiting operation, in no order. Tests and reports.
    pub(in crate::runtime) fn all(&self) -> impl Iterator<Item = &Waiting> {
        self.opens
            .values()
            .chain(self.closes.values())
            .chain(self.unsettled.values())
            .chain(self.expiries.values())
            .chain(self.parked.values().flatten().map(|(_, w)| w))
            .chain(self.planned.iter().map(|(_, w)| w))
    }

    /// A fresh key of the insertion order.
    fn seq(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    fn index(&mut self, key: Key, w: &Waiting) {
        if let Some(client) = &w.client {
            self.by_client.insert((client.clone(), key));
        }
        if let Some(session) = w.session {
            self.by_session.insert((session, key));
        }
        if let Some(connection) = w.connection {
            self.by_connection.insert((connection, key));
        }
    }

    fn unindex(&mut self, key: Key, id: &Identity) {
        if let Some(client) = &id.client {
            self.by_client.remove(&(client.clone(), key));
        }
        if let Some(session) = id.session {
            self.by_session.remove(&(session, key));
        }
        if let Some(connection) = id.connection {
            self.by_connection.remove(&(connection, key));
        }
    }

    /// Whether a close of `session` waits, planned or being stepped
    /// included.
    pub(in crate::runtime) fn closes_session(&self, session: SessionId) -> bool {
        self.blocked(Some(session))
    }

    fn blocked(&self, session: Option<SessionId>) -> bool {
        session.is_some_and(|s| self.blocking.get(&s).is_some_and(|n| *n > 0))
    }

    /// A session open, by the arrival `stamp` of its CONNECT.
    pub(in crate::runtime) fn push_open(&mut self, stamp: u64, w: Waiting) {
        let key = Key {
            stamp,
            rank: 1,
            seq: self.seq(),
        };
        self.mutations += 1;
        self.occupied += 1;
        if self.blocked(w.session) {
            self.park(Place::Open(key), w);
            return;
        }
        self.index(key, &w);
        self.opens.insert(key, w);
    }

    /// A close, Will end or detach intent of `generation`, by `stamp`,
    /// settled or not.
    pub(in crate::runtime) fn push_close(
        &mut self,
        stamp: u64,
        generation: ConnectionGeneration,
        settled: bool,
        w: Waiting,
    ) {
        let key = Key {
            stamp,
            rank: 0,
            seq: self.seq(),
        };
        self.mutations += 1;
        self.occupied += 1;
        self.close_of.insert(generation, key);
        self.index(key, &w);
        if let Some(session) = w.session {
            let count = self.blocking.entry(session).or_insert(0);
            *count += 1;
            if *count == 1 {
                self.park_session(session);
            }
        }
        if settled {
            self.closes.insert(key, w);
        } else {
            self.unsettled.insert(key, w);
        }
    }

    /// A due expiry, after every one queued before it.
    pub(in crate::runtime) fn push_expiry(&mut self, w: Waiting) {
        self.next_due += 1;
        let due = self.next_due;
        self.mutations += 1;
        self.occupied += 1;
        if let Some(session) = w.session {
            self.expiry_of.insert((session, due));
        }
        if self.blocked(w.session) {
            self.park(Place::Expiry(due), w);
            return;
        }
        self.expiries.insert(due, w);
    }

    fn park(&mut self, place: Place, w: Waiting) {
        let session = w.session.expect("a parked operation names its session");
        if matches!(place, Place::Expiry(_)) {
            self.parked_expiries += 1;
        }
        self.parked_count += 1;
        self.parked.entry(session).or_default().push((place, w));
    }

    /// The opens and expiries of `session` leave the scanned containers
    /// for its parking: a close of it now waits.
    fn park_session(&mut self, session: SessionId) {
        let opens: Vec<Key> = self
            .by_session
            .range((session, KEY_MIN)..)
            .take_while(|(s, _)| *s == session)
            .map(|(_, key)| *key)
            .filter(|key| self.opens.contains_key(key))
            .collect();
        for key in opens {
            let w = self.opens.remove(&key).expect("an open of the session");
            self.unindex(key, &w.identity());
            self.park(Place::Open(key), w);
        }
        let expiries: Vec<u64> = self
            .expiry_of
            .range((session, 0)..)
            .take_while(|(s, _)| *s == session)
            .map(|(_, due)| *due)
            .filter(|due| self.expiries.contains_key(due))
            .collect();
        let mut removed = false;
        for due in expiries {
            let w = self
                .expiries
                .remove(&due)
                .expect("an expiry of the session");
            self.park(Place::Expiry(due), w);
            removed = true;
        }
        if removed {
            self.background_removed();
        }
    }

    /// The last close of `session` left: its parked operations go back to
    /// their keys.
    fn promote(&mut self, session: SessionId) {
        let Some(parked) = self.parked.remove(&session) else {
            return;
        };
        for (place, w) in parked {
            self.parked_count -= 1;
            match place {
                Place::Open(key) => {
                    self.index(key, &w);
                    self.opens.insert(key, w);
                }
                Place::Expiry(due) => {
                    self.parked_expiries -= 1;
                    self.expiries.insert(due, w);
                }
                Place::Close(_) | Place::Unsettled(_) => {
                    unreachable!("closes are never parked")
                }
            }
        }
    }

    /// A removal from the background class: once it is empty, nothing is
    /// owed to it.
    fn background_removed(&mut self) {
        if self.expiries.is_empty() {
            self.turn = self.turn.background_emptied();
        }
    }

    /// Whether the background class waits (for the bits' writes).
    pub(in crate::runtime) fn background_waits(&self) -> bool {
        !self.expiries.is_empty()
    }

    /// The unsettled closes whose generation `settled` says now settled
    /// become candidates, at their keys.
    pub(in crate::runtime) fn settle(&mut self, mut settled: impl FnMut(&Waiting) -> bool) {
        if self.unsettled.is_empty() {
            return;
        }
        #[cfg(test)]
        {
            self.settle_walks += 1;
        }
        let ready: Vec<Key> = self
            .unsettled
            .iter()
            .filter(|(_, w)| settled(w))
            .map(|(key, _)| *key)
            .collect();
        if ready.is_empty() {
            return;
        }
        self.mutations += 1;
        for key in ready {
            let w = self.unsettled.remove(&key).expect("unsettled close");
            self.closes.insert(key, w);
        }
    }

    /// The expiries of a retired session go.
    pub(in crate::runtime) fn cancel_expiries(&mut self, session: SessionId) {
        let dues: Vec<u64> = self
            .expiry_of
            .range((session, 0)..)
            .take_while(|(s, _)| *s == session)
            .map(|(_, due)| *due)
            .collect();
        if dues.is_empty() {
            return;
        }
        self.mutations += 1;
        let mut removed = false;
        for due in dues {
            if self.expiries.remove(&due).is_some() {
                self.expiry_of.remove(&(session, due));
                self.occupied -= 1;
                removed = true;
            } else if let Some(parked) = self.parked.get_mut(&session) {
                let before = parked.len();
                parked.retain(|(place, _)| *place != Place::Expiry(due));
                if parked.len() < before {
                    self.parked_count -= 1;
                    self.parked_expiries -= 1;
                    self.occupied -= 1;
                    self.expiry_of.remove(&(session, due));
                }
                if parked.is_empty() {
                    self.parked.remove(&session);
                }
            }
            // A planned one stays: its step finds the session retired.
        }
        if removed {
            self.background_removed();
        }
    }

    /// The closes `left` names go without their step: nothing waits behind
    /// them any more, and what they parked goes back to its key. A planned
    /// one, or the one being stepped, stays.
    pub(in crate::runtime) fn withdraw_closes(&mut self, left: impl Fn(&Waiting) -> bool) {
        for settled in [true, false] {
            let (closes, place): (_, fn(Key) -> Place) = if settled {
                (&mut self.closes, Place::Close)
            } else {
                (&mut self.unsettled, Place::Unsettled)
            };
            let gone: Vec<_> = closes.extract_if(.., |_, w| left(w)).collect();
            for (key, w) in gone {
                self.depart(place(key), &w.identity());
            }
        }
    }

    /// The open of `connection`, closed while it waited, or withdrawn at
    /// its CONNECT deadline, goes; whether one waited. A planned one, or
    /// the one being stepped, stays.
    pub(in crate::runtime) fn forget_open_of(&mut self, connection: ConnectionGeneration) -> bool {
        let occupied = self.occupied;
        let keys: Vec<Key> = self
            .by_connection
            .range((connection, KEY_MIN)..)
            .take_while(|(c, _)| *c == connection)
            .map(|(_, key)| *key)
            .filter(|key| key.rank == 1 && self.opens.contains_key(key))
            .collect();
        for key in keys {
            let w = self.opens.remove(&key).expect("an open of the connection");
            self.unindex(key, &w.identity());
            self.mutations += 1;
            self.occupied -= 1;
        }
        // A parked open of the connection.
        let mut emptied = Vec::new();
        for (session, parked) in &mut self.parked {
            let before = parked.len();
            parked.retain(|(place, w)| {
                !(matches!(place, Place::Open(_)) && w.connection == Some(connection))
            });
            let gone = before - parked.len();
            if gone > 0 {
                self.parked_count -= gone;
                self.occupied -= gone;
                self.mutations += 1;
            }
            if parked.is_empty() {
                emptied.push(*session);
            }
        }
        for session in emptied {
            self.parked.remove(&session);
        }
        self.occupied < occupied
    }

    // ---- The planned set and its steps --------------------------------

    /// The next member of the planned set, for its step.
    pub(in crate::runtime) fn take_planned(&mut self) -> Option<Input> {
        self.count_call();
        let (place, w) = self.planned.pop_front()?;
        debug_assert!(self.current.is_none(), "one member at a time");
        self.set_ended = self.planned.is_empty();
        let id = w.identity();
        self.current = Some((place, id));
        Some(w.input)
    }

    /// Whether a member of a planned set is being stepped, and its class.
    pub(in crate::runtime) fn current_class(&self) -> Option<Class> {
        self.current.as_ref().map(|(place, _)| place.class())
    }

    /// The owner accepted the member being stepped: it leaves the queue.
    pub(in crate::runtime) fn member_applied(&mut self) {
        self.count_call();
        let Some((place, id)) = self.current.take() else {
            return;
        };
        self.depart(place, &id);
    }

    /// The member being stepped left without its step (its connection
    /// closed, or its takeover blocked again): it leaves the queue.
    /// Whether it was the last of its set (the set's end flag is taken):
    /// the set is then dispatched before anything else steps.
    pub(in crate::runtime) fn member_disposed(&mut self) -> bool {
        self.member_applied();
        std::mem::take(&mut self.set_ended)
    }

    fn depart(&mut self, place: Place, id: &Identity) {
        self.mutations += 1;
        self.occupied -= 1;
        match place {
            Place::Open(key) => self.unindex(key, id),
            Place::Close(key) | Place::Unsettled(key) => {
                self.unindex(key, id);
                if let Some(generation) = id.connection
                    && self.close_of.get(&generation) == Some(&key)
                {
                    self.close_of.remove(&generation);
                }
                if let Some(session) = id.session
                    && let Some(count) = self.blocking.get_mut(&session)
                {
                    *count -= 1;
                    if *count == 0 {
                        self.blocking.remove(&session);
                        self.promote(session);
                    }
                }
            }
            Place::Expiry(due) => {
                if let Some(session) = id.session {
                    self.expiry_of.remove(&(session, due));
                }
                if self
                    .planned
                    .iter()
                    .all(|(p, _)| !matches!(p, Place::Expiry(_)))
                {
                    self.background_removed();
                }
            }
        }
    }

    /// The owner refused the member being stepped: it goes back to its
    /// key, and so do the members behind it, and the latch is armed.
    /// `false` when no member was being stepped (the input is dropped).
    pub(in crate::runtime) fn member_refused(&mut self, input: Input) -> bool {
        let Some((place, id)) = self.current.take() else {
            return false;
        };
        self.latched = true;
        self.put_back(
            place,
            Waiting {
                input,
                client: id.client,
                session: id.session,
                connection: id.connection,
            },
        );
        while let Some((place, w)) = self.planned.pop_front() {
            self.put_back(place, w);
        }
        true
    }

    fn put_back(&mut self, place: Place, w: Waiting) {
        self.mutations += 1;
        match place {
            Place::Open(key) => {
                self.opens.insert(key, w);
            }
            Place::Close(key) => {
                self.closes.insert(key, w);
            }
            Place::Unsettled(key) => {
                self.unsettled.insert(key, w);
            }
            Place::Expiry(due) => {
                self.expiries.insert(due, w);
            }
        }
    }

    /// An answer of the store or a dispatch: a refused member may be
    /// admitted now.
    #[inline]
    pub(in crate::runtime) fn clear_latch(&mut self) {
        self.latched = false;
    }

    pub(in crate::runtime) fn latched(&self) -> bool {
        self.latched
    }

    /// Whether a plan may admit something that the last one did not:
    /// operations wait, no refused member waits for an answer, and the
    /// signature changed since the last plan that held, or what it read of
    /// a waiting operation did.
    #[inline]
    pub(in crate::runtime) fn plan_owed(
        &self,
        signature: &Signature,
        owner: &Owner,
        now: Option<u64>,
    ) -> bool {
        self.planned.is_empty()
            && self.current.is_none()
            && !self.latched
            && (self.held.as_ref() != Some(signature) || self.held_reads_changed(owner, now))
    }

    /// Whether what the last hold read of a waiting operation reads
    /// otherwise now (a session bound or unbound, created or retired): the
    /// hold no longer stands. Bounded by what that decision inspected.
    pub(in crate::runtime) fn held_reads_changed(&self, owner: &Owner, now: Option<u64>) -> bool {
        self.held_reads.iter().any(|(place, needs)| {
            let waiting = match place {
                Place::Open(key) => self.opens.get(key),
                Place::Close(key) => self.closes.get(key),
                Place::Unsettled(key) => self.unsettled.get(key),
                Place::Expiry(due) => self.expiries.get(due),
            };
            waiting.is_none_or(|w| needs_of(owner, &w.input, now) != *needs)
        })
    }

    /// The containers' change count, for the signature.
    #[inline]
    pub(in crate::runtime) fn mutations(&self) -> u64 {
        self.mutations
    }

    /// Whether candidates wait (interactive or background); unsettled
    /// and parked operations are none.
    pub(in crate::runtime) fn has_candidates(&self) -> bool {
        !(self.opens.is_empty() && self.closes.is_empty() && self.expiries.is_empty())
    }

    // ---- The choice ---------------------------------------------------

    /// The earlier interactive operation sharing the client, session or
    /// connection of the one at `key`.
    fn earlier_shares(&self, key: Key, w: &Waiting) -> bool {
        let below = |k: &Key| *k < key;
        w.client.as_ref().is_some_and(|c| {
            self.by_client
                .range((c.clone(), KEY_MIN)..)
                .next()
                .is_some_and(|(cc, k)| cc == c && below(k))
        }) || w.session.is_some_and(|s| {
            self.by_session
                .range((s, KEY_MIN)..)
                .next()
                .is_some_and(|(ss, k)| *ss == s && below(k))
        }) || w.connection.is_some_and(|g| {
            self.by_connection
                .range((g, KEY_MIN)..)
                .next()
                .is_some_and(|(gg, k)| *gg == g && below(k))
        })
    }

    /// `super::Live::eligible_set` over the real containers.
    fn eligible(
        &self,
        place: Place,
        w: &Waiting,
        sim: &[Sim],
        fenced: &[Option<SessionId>],
    ) -> bool {
        let shares = |f: &Sim| {
            (w.client.is_some() && f.client == w.client)
                || (w.session.is_some() && f.session == w.session)
                || (w.connection.is_some() && f.connection == w.connection)
        };
        if sim.iter().any(shares) {
            return false;
        }
        if w.session.is_some() && fenced.contains(&w.session) {
            return false;
        }
        match place {
            Place::Expiry(_) => !self.blocked(w.session),
            Place::Open(key) | Place::Close(key) | Place::Unsettled(key) => {
                !self.earlier_shares(key, w)
            }
        }
    }

    /// `super::Live::needs_empty`.
    fn needs_empty(
        needs: Needs,
        sim: &[Sim],
        fenced: usize,
        ext: &External,
        limits: Limits,
    ) -> bool {
        let fresh = sim.iter().filter(|f| f.creates_session).count();
        let fencing = sim.iter().filter(|f| f.may_fence).count();
        (needs.creates_session && fresh >= ext.fresh_room)
            || (needs.may_fence && fenced + fencing >= limits.places)
    }

    /// The next interactive candidate, after these of the closes and of the
    /// opens, in one key order; `None` for a line that is not looked at.
    fn next_interactive(
        &self,
        closes: Option<Option<Key>>,
        opens: Option<Option<Key>>,
    ) -> Option<(Place, &Waiting)> {
        fn next(
            line: &BTreeMap<Key, Waiting>,
            after: Option<Option<Key>>,
        ) -> Option<(&Key, &Waiting)> {
            let from = after?.map_or(Bound::Unbounded, Bound::Excluded);
            line.range((from, Bound::Unbounded)).next()
        }
        match (next(&self.closes, closes), next(&self.opens, opens)) {
            (Some((ck, cw)), Some((ok, _))) if ck < ok => Some((Place::Close(*ck), cw)),
            (_, Some((ok, ow))) => Some((Place::Open(*ok), ow)),
            (Some((ck, cw)), None) => Some((Place::Close(*ck), cw)),
            (None, None) => None,
        }
    }

    fn next_background(&self, after: Option<u64>) -> Option<(Place, &Waiting)> {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.expiries
            .range((from, Bound::Unbounded))
            .next()
            .map(|(due, w)| (Place::Expiry(*due), w))
    }

    /// The first operation of a class that may start beside `sim`, in its order
    /// from where the choice has `gone`: an `end` or an `open` only if one more
    /// has its place and its receipt. It goes past those that change the routes
    /// while they are held, as many in each line as there are places, and looks
    /// no further there. With its needs, if they were read.
    fn next_to_start(
        &self,
        background: bool,
        (ends, opens): (bool, bool),
        sim: &[Sim],
        asked: &Asked<'_>,
        gone: &mut Gone,
    ) -> Option<(Place, &Waiting, Option<Needs>)> {
        let within = |passed: usize| passed < asked.limits.places;
        loop {
            let next = if background {
                (ends && within(gone.expiries.1))
                    .then(|| self.next_background(gone.expiries.0))
                    .flatten()
            } else {
                self.next_interactive(
                    (ends && within(gone.closes.1)).then_some(gone.closes.0),
                    (opens && within(gone.opens.1)).then_some(gone.opens.0),
                )
            };
            let (place, w) = next?;
            gone.walked += 1;
            let passed = match place {
                Place::Expiry(due) => {
                    gone.expiries.0 = Some(due);
                    &mut gone.expiries.1
                }
                Place::Open(key) => {
                    gone.opens.0 = Some(key);
                    &mut gone.opens.1
                }
                Place::Close(key) | Place::Unsettled(key) => {
                    gone.closes.0 = Some(key);
                    &mut gone.closes.1
                }
            };
            let needs = (asked.held).then(|| needs_of(asked.owner, &w.input, asked.now));
            if needs.is_some_and(|needs| needs.mutates_routes) {
                *passed += 1;
            } else if self.eligible(place, w, sim, &asked.fenced) {
                return Some((place, w, needs));
            }
        }
    }

    /// The operation for which nothing joins the `live` ones, if there is one:
    /// the first of the class that does not lead them that may start.
    fn closes_the_cohort(
        &self,
        ext: &External,
        live: &[Sim],
        asked: &Asked<'_>,
        gone: &mut Gone,
    ) -> Option<(Place, Option<Needs>)> {
        let fits = (ext.receipt(false, 0), ext.receipt(true, 0));
        self.next_to_start(!self.turn.cohort_bg, fits, live, asked, gone)
            .map(|(place, _, needs)| (place, needs))
    }

    /// `super::plan` over the real containers: the decision, and the
    /// members admitted in their order. Changes nothing.
    pub(in crate::runtime) fn decide(
        &self,
        owner: &Owner,
        ext: &External,
        now: Option<u64>,
        limits: Limits,
    ) -> Decided {
        // The last operation judged: on a hold, the one it held on; a
        // hold or nothing judges no other without admitting it.
        let mut reads: Option<(Place, Needs)> = None;
        if !self.has_candidates() {
            return Decided::new(Decision::Nothing, 0, reads);
        }
        let live: Vec<Sim> = owner.lifecycle_profiles().map(Sim::from).collect();
        let asked = Asked {
            owner,
            now,
            held: ext.holds_route_changes(live.iter().any(|f| f.mutates_routes)),
            fenced: owner.fenced_end_sessions().collect(),
            limits,
        };
        let empty = live.is_empty();
        if ext.full()
            || ext.route_retry_ready
            || asked.fenced.len() >= limits.places
            || live.len() >= limits.places
        {
            return Decided::new(Decision::Hold, 0, reads);
        }
        let mut gone = Gone::default();
        if !empty
            && let Some((place, needs)) = self.closes_the_cohort(ext, &live, &asked, &mut gone)
        {
            let reads = needs.map(|needs| (place, needs));
            return Decided::new(Decision::Hold, gone.walked, reads);
        }
        let cap = (limits.places - live.len()).min(ext.room);
        let bg_leads = if empty {
            self.turn.bg_next && !self.expiries.is_empty()
        } else {
            self.turn.cohort_bg
        };
        let other_ends = if bg_leads {
            !self.closes.is_empty()
        } else {
            !self.expiries.is_empty()
        };
        let mut sim = live;
        let mut out: Vec<Place> = Vec::new();
        // Beside live flights the other class has no eligible operation
        // (the hold above): flights only join, so it has none in the whole
        // set and is not walked again.
        for (bg, end_places) in limits.passes(bg_leads, empty, other_ends) {
            while out.len() < cap {
                let ends = sim.iter().filter(|f| !f.opens).count() < end_places;
                let fits = (
                    ends && ext.receipt(false, out.len()),
                    ext.receipt(true, out.len()),
                );
                let Some((place, w, needs)) = self.next_to_start(bg, fits, &sim, &asked, &mut gone)
                else {
                    break;
                };
                let needs = needs.unwrap_or_else(|| needs_of(owner, &w.input, now));
                reads = Some((place, needs));
                // One that needs an empty lifecycle joins only an empty
                // one: otherwise the set ends, or holds when empty.
                if Self::needs_empty(needs, &sim, asked.fenced.len(), ext, limits)
                    && !sim.is_empty()
                {
                    let decision = if out.is_empty() {
                        Decision::Hold
                    } else {
                        Decision::Admit(out)
                    };
                    return Decided::new(decision, gone.walked, reads);
                }
                sim.push(Sim {
                    client: w.client.clone(),
                    session: w.session,
                    connection: w.connection,
                    opens: needs.opens,
                    creates_session: needs.creates_session,
                    may_fence: needs.may_fence,
                    mutates_routes: needs.mutates_routes,
                });
                out.push(place);
            }
        }
        let decision = if out.is_empty() {
            Decision::Nothing
        } else {
            Decision::Admit(out)
        };
        Decided::new(decision, gone.walked, reads)
    }

    /// Adopts a decision of `decide` (`walked`: the operations it
    /// inspected): the members admitted move to the planned set, in their
    /// order; a hold or nothing records `signature`.
    pub(in crate::runtime) fn adopt(&mut self, decided: Decided, signature: Signature) -> Planned {
        let Decided {
            decision,
            walked,
            reads,
        } = decided;
        #[cfg(test)]
        {
            self.walked = (walked, self.walked.1.max(walked));
        }
        let _ = walked;
        self.held_reads = match decision {
            Decision::Admit(_) => None,
            Decision::Hold | Decision::Nothing => reads,
        };
        match decision {
            Decision::Admit(members) => {
                self.held = None;
                let n = members.len();
                for place in members {
                    let w = match place {
                        Place::Open(key) => self.opens.remove(&key),
                        Place::Close(key) => self.closes.remove(&key),
                        Place::Unsettled(key) => self.unsettled.remove(&key),
                        Place::Expiry(due) => self.expiries.remove(&due),
                    }
                    .expect("a planned member waits");
                    self.planned.push_back((place, w));
                }
                Planned::Admit(n)
            }
            Decision::Hold => {
                self.held = Some(signature);
                Planned::Hold
            }
            Decision::Nothing => {
                self.held = Some(signature);
                Planned::Nothing
            }
        }
    }

    /// The planned members' inputs, mutably: the opens take the clock
    /// read for their step.
    pub(in crate::runtime) fn planned_inputs_mut(&mut self) -> impl Iterator<Item = &mut Input> {
        self.planned.iter_mut().map(|(_, w)| &mut w.input)
    }

    /// Whether an operation of the class that does not lead the live cohort
    /// waits and may start: the cohort is closed (a fenced end issued again
    /// at its deadline joins it only if not).
    pub(in crate::runtime) fn cohort_closed(
        &self,
        owner: &Owner,
        ext: &External,
        now: Option<u64>,
        limits: Limits,
    ) -> bool {
        if owner.lifecycle_count() == 0 {
            return false;
        }
        let live: Vec<Sim> = owner.lifecycle_profiles().map(Sim::from).collect();
        let asked = Asked {
            owner,
            now,
            held: ext.holds_route_changes(live.iter().any(|f| f.mutates_routes)),
            fenced: owner.fenced_end_sessions().collect(),
            limits,
        };
        self.closes_the_cohort(ext, &live, &asked, &mut Gone::default())
            .is_some()
    }

    /// Whether an operation that changes the routes is among the first of its
    /// line and could start once the live operations and the subscription
    /// changes in flight are answered: a change that waits lets it go first, and
    /// none joins those in flight. The first of a line are as many as there are
    /// places: the others come closer while these go. The fenced ends that fill
    /// their places hold it for longer than these answers: it does not count.
    pub(in crate::runtime) fn route_change_waits(
        &self,
        owner: &Owner,
        ext: &External,
        now: Option<u64>,
        limits: Limits,
    ) -> bool {
        let live: Vec<Sim> = owner.lifecycle_profiles().map(Sim::from).collect();
        let fenced: Vec<Option<SessionId>> = owner.fenced_end_sessions().collect();
        let waits = |place: Place, w: &Waiting| {
            fenced.len() < limits.places && self.eligible(place, w, &live, &fenced) && {
                let needs = needs_of(owner, &w.input, now);
                needs.mutates_routes && ext.receipt(needs.opens, 0)
            }
        };
        let closes = self.closes.iter().map(|(key, w)| (Place::Close(*key), w));
        let opens = self.opens.iter().map(|(key, w)| (Place::Open(*key), w));
        let expiries = self
            .expiries
            .iter()
            .map(|(due, w)| (Place::Expiry(*due), w));
        closes
            .take(limits.places)
            .chain(opens.take(limits.places))
            .chain(expiries.take(limits.places))
            .any(|(place, w)| waits(place, w))
    }

    // ---- Views for the check and the tests ---------------------------

    /// The interactive candidates (settled closes and opens), the
    /// background ones and the unsettled closes, each in key order, with
    /// their places.
    pub(in crate::runtime) fn classes(&self) -> (Members<'_>, Members<'_>, Members<'_>) {
        let mut interactive: Vec<(Place, &Waiting)> = self
            .closes
            .iter()
            .map(|(k, w)| (Place::Close(*k), w))
            .chain(self.opens.iter().map(|(k, w)| (Place::Open(*k), w)))
            .collect();
        interactive.sort_by_key(|(place, _)| match place {
            Place::Open(k) | Place::Close(k) | Place::Unsettled(k) => *k,
            Place::Expiry(_) => unreachable!("interactive"),
        });
        let background = self
            .expiries
            .iter()
            .map(|(d, w)| (Place::Expiry(*d), w))
            .collect();
        let unsettled = self
            .unsettled
            .iter()
            .map(|(k, w)| (Place::Unsettled(*k), w))
            .collect();
        (interactive, background, unsettled)
    }

    /// Every expiry waiting goes, as if its session were retired (tests).
    #[cfg(test)]
    pub(in crate::runtime) fn cancel_all_expiries(&mut self) {
        let sessions: BTreeSet<SessionId> = self.expiry_of.iter().map(|(s, _)| *s).collect();
        for session in sessions {
            self.cancel_expiries(session);
        }
    }

    /// The kept counts and indexes agree with the containers (tests).
    #[cfg(test)]
    pub(in crate::runtime) fn check_consistent(&self) {
        let mut blocking: BTreeMap<SessionId, u32> = BTreeMap::new();
        let mut close_of = BTreeMap::new();
        let mut by_client = BTreeSet::new();
        let mut by_session = BTreeSet::new();
        let mut by_connection = BTreeSet::new();
        let mut interactive = |key: Key, w: &Waiting, close: bool| {
            if let Some(c) = &w.client {
                by_client.insert((c.clone(), key));
            }
            if let Some(s) = w.session {
                by_session.insert((s, key));
                if close {
                    *blocking.entry(s).or_insert(0) += 1;
                }
            }
            if let Some(g) = w.connection {
                by_connection.insert((g, key));
                if close {
                    close_of.insert(g, key);
                }
            }
        };
        for (k, w) in &self.opens {
            interactive(*k, w, false);
        }
        for (k, w) in self.closes.iter().chain(&self.unsettled) {
            interactive(*k, w, true);
        }
        let mut expiry_of = BTreeSet::new();
        for (d, w) in &self.expiries {
            expiry_of.insert((w.session.expect("an expiry names its session"), *d));
        }
        for (place, w) in &self.planned {
            match place {
                Place::Open(k) => interactive(*k, w, false),
                Place::Close(k) | Place::Unsettled(k) => interactive(*k, w, true),
                Place::Expiry(d) => {
                    expiry_of.insert((w.session.expect("an expiry names its session"), *d));
                }
            }
        }
        if let Some((place, id)) = &self.current {
            let w = Waiting {
                input: Input::DiscoverWills,
                client: id.client.clone(),
                session: id.session,
                connection: id.connection,
            };
            match place {
                Place::Open(k) => interactive(*k, &w, false),
                Place::Close(k) | Place::Unsettled(k) => interactive(*k, &w, true),
                Place::Expiry(d) => {
                    expiry_of.insert((w.session.expect("an expiry names its session"), *d));
                }
            }
        }
        #[allow(clippy::drop_non_drop)]
        drop(interactive);
        let mut parked = 0;
        let mut parked_expiries = 0;
        for (session, ops) in &self.parked {
            assert!(
                blocking.get(session).is_some_and(|n| *n > 0),
                "an operation parked while no close of its session waits"
            );
            for (place, w) in ops {
                parked += 1;
                assert_eq!(w.session, Some(*session), "parked under another session");
                if let Place::Expiry(d) = place {
                    parked_expiries += 1;
                    expiry_of.insert((*session, *d));
                }
            }
        }
        assert_eq!(self.blocking, blocking, "blocking closes out of step");
        assert_eq!(self.close_of, close_of, "close index out of step");
        assert_eq!(self.by_client, by_client, "client index out of step");
        assert_eq!(self.by_session, by_session, "session index out of step");
        assert_eq!(
            self.by_connection, by_connection,
            "connection index out of step"
        );
        assert_eq!(self.expiry_of, expiry_of, "expiry index out of step");
        assert_eq!(self.parked_count, parked, "parked count out of step");
        assert_eq!(
            self.occupied,
            self.len() + usize::from(self.current.is_some()),
            "occupancy out of step"
        );
        assert_eq!(
            self.parked_expiries, parked_expiries,
            "parked expiries out of step"
        );
        for (s, _) in self
            .opens
            .values()
            .filter_map(|w| w.session.map(|s| (s, ())))
        {
            assert!(
                !self.blocked(Some(s)),
                "an open of a blocked session is scanned"
            );
        }
        for w in self.expiries.values() {
            assert!(
                !self.blocked(w.session),
                "an expiry of a blocked session is scanned"
            );
        }
        if self.expiries.is_empty() {
            assert!(
                !self.turn.bg_next,
                "the background is owed a turn while empty"
            );
        }
    }
}

/// The check of every plan in test builds: the decision recomputed by
/// the explored pure function (`super::plan`) from the real containers,
/// the live flights and fenced ends the owner holds and the same external
/// conditions, equal to the runtime's.
#[cfg(test)]
impl LifecycleQueue {
    pub(in crate::runtime) fn check_decision(
        &self,
        owner: &Owner,
        ext: &External,
        now: Option<u64>,
        limits: Limits,
        decision: &Decision,
    ) {
        use super::{Entry, Flight, Live};
        let mut clients: BTreeMap<SharedBytes, u64> = BTreeMap::new();
        let mut unique = 1u64 << 40;
        let mut client = |c: &Option<SharedBytes>| -> u64 {
            match c {
                Some(c) => {
                    let next = clients.len() as u64 + 1;
                    *clients.entry(c.clone()).or_insert(next)
                }
                None => {
                    unique += 1;
                    unique
                }
            }
        };
        let (interactive, background, unsettled) = self.classes();
        // One total order over the interactive candidates and the
        // unsettled closes.
        let mut order: Vec<Key> = interactive
            .iter()
            .chain(&unsettled)
            .map(|(place, _)| match place {
                Place::Open(k) | Place::Close(k) | Place::Unsettled(k) => *k,
                Place::Expiry(_) => unreachable!("interactive"),
            })
            .collect();
        order.sort();
        let rank = |k: &Key| order.binary_search(k).expect("ordered") as u64;
        let mut entry =
            |place: Place, w: &Waiting| -> Entry<u64, SessionId, ConnectionGeneration> {
                let needs = needs_of(owner, &w.input, now);
                Entry {
                    key: match place {
                        Place::Open(k) | Place::Close(k) | Place::Unsettled(k) => rank(&k),
                        Place::Expiry(d) => d,
                    },
                    opens: needs.opens,
                    creates_session: needs.creates_session,
                    may_fence: needs.may_fence,
                    mutates_routes: needs.mutates_routes,
                    client: client(&w.client),
                    session: w.session,
                    connection: w.connection,
                }
            };
        let i: Vec<_> = interactive.iter().map(|(p, w)| entry(*p, w)).collect();
        let b: Vec<_> = background.iter().map(|(p, w)| entry(*p, w)).collect();
        let u: Vec<_> = unsettled.iter().map(|(p, w)| entry(*p, w)).collect();
        let flights: Vec<Flight<u64, SessionId, ConnectionGeneration>> = owner
            .lifecycle_profiles()
            .map(|p| Flight {
                opens: p.opens,
                creates_session: p.creates_session,
                may_fence: p.may_fence,
                mutates_routes: p.mutates_routes,
                client: client(&Some(p.client_id)),
                session: p.session,
                connection: p.connection,
            })
            .collect();
        let fenced: Vec<Option<SessionId>> = owner.fenced_end_sessions().collect();
        let live = Live {
            flights: &flights,
            fenced: &fenced,
            in_writer: false,
        };
        let pure = super::plan(&i, &b, &u, self.turn, &live, ext, limits);
        let expected = match pure {
            super::Planned::Hold => Decision::Hold,
            super::Planned::Nothing => Decision::Nothing,
            super::Planned::Admit(members) => Decision::Admit(
                members
                    .into_iter()
                    .map(|(class, key)| {
                        match class {
                            Class::Background => background
                                .iter()
                                .find(|(p, _)| *p == Place::Expiry(key))
                                .map(|(p, _)| *p),
                            Class::Interactive => interactive
                                .iter()
                                .find(|(p, _)| match p {
                                    Place::Open(k) | Place::Close(k) => rank(k) == key,
                                    _ => false,
                                })
                                .map(|(p, _)| *p),
                        }
                        .expect("a member of the pure plan waits")
                    })
                    .collect(),
            ),
        };
        assert_eq!(
            *decision,
            expected,
            "lifecycle_plan_out_of_step: the runtime's plan differs from the explored function \
             (turn {:?}, external {ext:?}, live {}, fenced {})",
            self.turn,
            flights.len(),
            fenced.len()
        );
    }
}

/// Waiting operations with their places, in key order.
pub(in crate::runtime) type Members<'a> = Vec<(Place, &'a Waiting)>;

/// A decision of `LifecycleQueue::decide`, the entries it inspected and
/// what it read of the owner's view of each it judged.
pub(in crate::runtime) struct Decided {
    pub(in crate::runtime) decision: Decision,
    pub(in crate::runtime) walked: usize,
    reads: Option<(Place, Needs)>,
}

impl Decided {
    fn new(decision: Decision, walked: usize, reads: Option<(Place, Needs)>) -> Self {
        Self {
            decision,
            walked,
            reads,
        }
    }
}

/// The decision of `LifecycleQueue::decide`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum Decision {
    Admit(Vec<Place>),
    Hold,
    Nothing,
}
