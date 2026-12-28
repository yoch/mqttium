//! The retained messages served to new subscriptions: with the SUBSCRIBE that
//! asks for them, or in pages.

use mqttiumd_contract::outcome::ReplayOrder;
use std::collections::BTreeMap;
use std::slice;

use mqttiumd_contract::capacity::{References, Resource};
use mqttiumd_contract::command::{Command, Recipe};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, PublicationId, PublicationSeq, Revision, SessionId,
};
use mqttiumd_contract::message_expiry::{ExpiryState, MessageTime};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::outcome::{CommitFacts, RejectReason};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, SubscriptionOptions, WorkCursor};
use mqttiumd_contract::replay_page::{self, InlineBounds, ReplayPage};
use mqttiumd_contract::retained::ReplaySubscriptions;
use mqttiumd_store_api::{
    Accounts, Applied, ReadBudget, ReplayStreamRecord, RetainedRecord, UnknownCause,
};

use crate::messages::{Delivery, Rest};
use crate::tables::VSession;
use crate::{CommitErr, Ruling, Step, VolatileStore, read, text_of};

const FAILED: CommitErr = CommitErr::Refused(RejectReason::PreconditionFailed);

/// The replays under way.
#[derive(Debug, Default)]
pub(crate) struct Streams {
    rows: OrderedMap<(SessionId, SharedBytes), ReplayStreamRecord>,
    /// Their filters in the order they are served: by cut-off, then by the
    /// bytes of the filter. A cut-off is one SUBSCRIBE, of few filters.
    served: BTreeMap<(SessionId, Revision), Vec<SharedBytes>>,
}

impl Streams {
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) fn rows(&self) -> &OrderedMap<(SessionId, SharedBytes), ReplayStreamRecord> {
        &self.rows
    }

    /// Each in the order a recovery lists them, with its place among those of
    /// its cut-off.
    pub(crate) fn in_order(&self) -> impl Iterator<Item = (SessionId, Revision, usize)> + '_ {
        self.served.iter().flat_map(|((session, cutoff), filters)| {
            (0..filters.len()).map(move |place| (*session, *cutoff, place))
        })
    }

    pub(crate) fn at(
        &self,
        session: SessionId,
        cutoff: Revision,
        place: usize,
    ) -> Option<&SharedBytes> {
        self.served.get(&(session, cutoff))?.get(place)
    }

    /// The replay of `session` that is served next: the only one that may have
    /// gone on from its beginning.
    #[inline]
    pub(crate) fn first(&self, session: SessionId) -> Option<(Revision, &SharedBytes)> {
        if self.served.is_empty() {
            return None;
        }
        let of_session = (session, Revision::new(0))..=(session, Revision::new(u64::MAX));
        let ((_, cutoff), filters) = self.served.range(of_session).next()?;
        Some((*cutoff, filters.first()?))
    }

    /// The cut-off of the oldest replay of `session`. The messages committed
    /// after it wait for its end.
    #[inline]
    pub(crate) fn frontier(&self, session: SessionId) -> Option<Revision> {
        self.first(session).map(|(cutoff, _)| cutoff)
    }

    /// What the replays of `session` take of the memory of the messages.
    pub(crate) fn own_bytes(&self, session: SessionId) -> u64 {
        let first = self.first(session);
        let row = first.and_then(|(_, filter)| self.rows.get(&(session, filter.clone())));
        row.map_or(0, ReplayStreamRecord::own_bytes)
    }

    pub(crate) fn insert(
        &mut self,
        session: SessionId,
        filter: SharedBytes,
        row: ReplayStreamRecord,
    ) {
        let filters = self.served.entry((session, row.cutoff_rev)).or_default();
        let place = filters.partition_point(|other| *other < filter);
        filters.insert(place, filter.clone());
        self.rows.insert((session, filter), row);
    }

    /// The replay of `filter` starts, or starts again, from its first topic.
    pub(crate) fn start(&mut self, session: SessionId, filter: &SharedBytes, cutoff_rev: Revision) {
        self.stop(session, filter);
        let row = ReplayStreamRecord {
            cutoff_rev,
            after_topic: None,
        };
        self.insert(session, filter.clone(), row);
    }

    /// The replay of `filter` goes on after the topic `after`, or ends.
    fn go_on(&mut self, session: SessionId, filter: &SharedBytes, after: Option<Vec<u8>>) {
        if after.is_none() {
            self.stop(session, filter);
        } else if let Some(row) = self.rows.get_mut(&(session, filter.clone())) {
            row.after_topic = after;
        }
    }

    /// The replay of `filter` ends, if one is under way: what it took of the
    /// memory of the messages.
    pub(crate) fn stop(&mut self, session: SessionId, filter: &SharedBytes) -> u64 {
        if self.rows.is_empty() {
            return 0;
        }
        let Some(row) = self.rows.remove(&(session, filter.clone())) else {
            return 0;
        };
        let cutoff = (session, row.cutoff_rev);
        if let Some(filters) = self.served.get_mut(&cutoff) {
            filters.retain(|other| other != filter);
            if filters.is_empty() {
                self.served.remove(&cutoff);
            }
        }
        row.own_bytes()
    }

    /// The filters whose replay to `session` is under way.
    pub(crate) fn filters_of(&self, session: SessionId) -> Vec<SharedBytes> {
        let all = (session, Revision::new(0))..=(session, Revision::new(u64::MAX));
        let filters = self.served.range(all).flat_map(|(_, filters)| filters);
        filters.cloned().collect()
    }

    /// Every replay of `session` ends: what they took of the memory of the
    /// messages.
    pub(crate) fn stop_all(&mut self, session: SessionId) -> u64 {
        let taken = self.own_bytes(session);
        while let Some(cutoff) = self.frontier(session) {
            for filter in self.served.remove(&(session, cutoff)).unwrap_or_default() {
                self.rows.remove(&(session, filter));
            }
        }
        taken
    }
}

/// The retained messages a replay serves, in the order it numbers its copies,
/// each with the QoS of its copy and with what the copy takes of it.
pub(crate) type Served = Vec<(PublicationId, Qos, Rest)>;

/// How a SUBSCRIBE is served the retained messages it asks for.
pub(crate) enum Replay {
    /// With it. `withheld`: its filters match another message, which the
    /// policy kept from it.
    AtOnce { served: Served, withheld: bool },
    /// In pages, which follow it.
    InPages,
}

/// What a page serves.
pub(crate) struct Page {
    pub served: Served,
    /// The last node of the topic tree it visited; None when none is left.
    after: Option<Vec<u8>>,
    pub withheld: bool,
}

/// What a frame of the log says of a command, beside the command.
#[derive(Clone, Copy)]
pub(crate) enum Framed<'a> {
    /// No policy changed what it did. A SUBSCRIBE was served at once.
    AsIs,
    /// It served these messages, in order.
    Served(&'a [PublicationId]),
    /// The retained messages it asks for come in pages.
    InPages,
}

/// Who a replay is for, and when.
struct Reader<'a> {
    store: &'a VolatileStore,
    session: &'a VSession,
    observed: Option<MessageTime>,
    /// The messages that the log says it served, those that are left. Without
    /// them the policy of the store rules.
    framed: Option<slice::Iter<'a, PublicationId>>,
    withheld: bool,
}

impl<'a> Reader<'a> {
    fn new(
        store: &'a VolatileStore,
        session: SessionId,
        observed: Option<MessageTime>,
        framed: Option<&'a [PublicationId]>,
    ) -> Step<Self> {
        Ok(Self {
            store,
            session: store.sessions.get(&session).ok_or(FAILED)?,
            observed,
            framed: framed.map(<[_]>::iter),
            withheld: false,
        })
    }

    /// The copy of the retained message `value` of `topic` that a subscription
    /// with `options`, granted `most`, is served; None if it is not.
    ///
    /// The subscriber may read it and its producer may still write it
    /// (`check_retain_source`, which the policy answers through `can_write`),
    /// under the rights in force now.
    fn copy_of(
        &mut self,
        topic: &[u8],
        value: &RetainedRecord,
        options: SubscriptionOptions,
        most: Qos,
    ) -> Step<Option<(PublicationId, Qos, Rest)>> {
        let client = self.session.client_id.as_slice();
        if options.no_local() && value.producer_client_id.as_slice() == client {
            return Ok(None);
        }
        if let Some(left) = &mut self.framed {
            if left.as_slice().first() != Some(&value.publication) {
                return Ok(None);
            }
            left.next();
        } else if let Some(policy) = self.store.access.0.as_deref() {
            let owner = self.session.owner.as_ref().map(SharedBytes::as_slice);
            let producer = value.producer_owner.as_deref();
            if !(policy.can_read(owner, client, topic)
                && policy.can_write(producer, &value.producer_client_id, topic))
            {
                self.withheld = true;
                return Ok(None);
            }
        }
        let message = self.store.messages.get(&value.publication);
        let message = message.ok_or(FAILED)?;
        let fresh = match (message.expiry(), self.observed) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(expiry), Some(now)) => expiry.state(now) != ExpiryState::Expired,
        };
        if !fresh {
            return Ok(None);
        }
        let rest = self.store.rest_of(value.publication, message);
        let rest = rest.map_err(UnknownCause::Read)?.into_owned();
        Ok(Some((value.publication, rest.qos.min(most), rest)))
    }
}

/// The copies a replay makes, before it makes them.
#[derive(Default)]
struct Copies {
    /// The copy, its QoS, and the retained message it is of.
    rows: Vec<(PublicationId, Qos, (PublicationId, Rest))>,
    costs: Accounts,
    above_qos0: u32,
}

/// The clock of a SUBSCRIBE that carries one.
fn observed(recipe: &Recipe) -> Option<MessageTime> {
    match recipe {
        Recipe::TimedReplaySubscriptions(value) => Some(value.observed),
        _ => None,
    }
}

impl VolatileStore {
    /// What a SUBSCRIBE serves itself of the retained messages it asks for, in
    /// place of `InlineBounds::default`.
    pub fn set_inline_replays(&mut self, bounds: InlineBounds) {
        self.inline_replays = bounds;
    }

    /// What the access policy and the settings of this run decide of
    /// `recipe`, a command not settled yet, or why nothing says it. The log
    /// asks before it writes, and its frame says it: a recovery has neither
    /// the policy, nor a purge under way, nor those settings.
    pub(crate) fn ruling(&self, recipe: &Recipe) -> Result<Ruling, UnknownCause> {
        let ruling = if self.fenced_by_purge(recipe)? {
            Ruling::Fenced
        } else if let Some(replay) = recipe.replay_subscriptions() {
            Ruling::Subscribe(self.replay_of(replay, observed(recipe), self.inline_replays, None))
        } else if let Recipe::ReplayPage(page) = recipe {
            Ruling::Page(self.page_of(page, None))
        } else {
            Ruling::AsIs
        };
        match ruling {
            Ruling::Subscribe(Err(CommitErr::NotWritten(cause)))
            | Ruling::Page(Err(CommitErr::NotWritten(cause))) => Err(cause),
            ruling => Ok(ruling),
        }
    }

    /// Runs again a command as a frame of the log says that it ran; None if it
    /// did not run so on this state.
    pub(crate) fn apply_framed(
        &mut self,
        command: &Command,
        framed: Framed<'_>,
    ) -> Option<Applied> {
        let recipe = command.recipe.get();
        let named = match framed {
            Framed::Served(named) => Some(named),
            _ => None,
        };
        let ruling = match (recipe.replay_subscriptions(), recipe, framed) {
            (Some(_), _, Framed::InPages) => Ruling::Subscribe(Ok(Replay::InPages)),
            (Some(replay), ..) => {
                let bounds = InlineBounds::WHOLE;
                Ruling::Subscribe(self.replay_of(replay, observed(recipe), bounds, named))
            }
            (None, _, Framed::InPages) => return None,
            (None, Recipe::ReplayPage(page), _) => Ruling::Page(self.page_of(page, named)),
            (None, _, Framed::AsIs) => Ruling::AsIs,
            (None, _, Framed::Served(_)) => return None,
        };
        // Each message it names is retained, in this order, and served.
        let served = match &ruling {
            Ruling::Subscribe(Ok(Replay::AtOnce { served, .. })) => Some(served),
            Ruling::Page(Ok(page)) => Some(&page.served),
            _ => None,
        };
        if named.is_some_and(|named| served.is_none_or(|served| served.len() != named.len())) {
            return None;
        }
        Some(self.apply_ruled(command, ruling))
    }

    /// For each change of a SUBSCRIBE, whether it is owed the retained
    /// messages of its filter, and at which QoS at most.
    fn owed(
        &self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
    ) -> Step<Vec<Option<Qos>>> {
        replay_page::replays(changes, |filter| {
            let targets = self.routes.get(filter.as_slice());
            Ok(targets.is_some_and(|targets| targets.get(session).is_some()))
        })
    }

    /// How the retained messages that `command` asks for are served, within
    /// `bounds`.
    fn replay_of(
        &self,
        command: &ReplaySubscriptions,
        observed: Option<MessageTime>,
        bounds: InlineBounds,
        framed: Option<&[PublicationId]>,
    ) -> Step<Replay> {
        let session = command.update.session;
        let changes = command.update.changes.as_slice();
        let asked: Vec<_> = changes
            .iter()
            .zip(self.owed(session, changes)?)
            .filter_map(|(change, owed)| owed.map(|most| (change, most)))
            .collect();
        let walks = asked
            .iter()
            .map(|(change, _)| self.retained.walk(change.topic.as_slice(), None));
        let replaying = self.streams.frontier(session).is_some();
        let Some(found) = replay_page::inline(walks, bounds, replaying) else {
            return if bounds == InlineBounds::WHOLE {
                let short = RejectReason::CapacityExceeded(Resource::References);
                Err(CommitErr::Refused(short))
            } else {
                Ok(Replay::InPages)
            };
        };
        let mut reader = Reader::new(self, session, observed, framed)?;
        let mut served = Vec::with_capacity(found.len());
        for message in found {
            let (change, most) = asked[message.walk];
            served.extend(reader.copy_of(message.topic, message.value, change.options, most)?);
        }
        Ok(Replay::AtOnce {
            served,
            withheld: reader.withheld,
        })
    }

    /// What `command` serves of the replay it goes on with, the first of its
    /// session, for the subscription as it is now.
    fn page_of(&self, command: &ReplayPage, framed: Option<&[PublicationId]>) -> Step<Page> {
        let session = command.session;
        if self.streams.first(session) != Some((command.expected_cutoff_rev, &command.filter)) {
            return Err(FAILED);
        }
        let stream = self.streams.rows.get(&(session, command.filter.clone()));
        let stream = stream.ok_or(FAILED)?;
        let targets = self.routes.get(command.filter.as_slice());
        let route = targets.and_then(|targets| targets.get(session));
        let route = route.ok_or(FAILED)?;
        let mut reader = Reader::new(self, session, Some(command.observed), framed)?;
        let mut served = Vec::new();
        let walk = self
            .retained
            .walk(command.filter.as_slice(), stream.after_topic.as_deref());
        let page = replay_page::page(walk, command.limit, |topic, value| {
            // One stored since went to the session as any message does.
            if value.stored_rev > stream.cutoff_rev {
                return Ok(false);
            }
            let copy = reader.copy_of(topic, value, route.options, route.qos)?;
            let is_served = copy.is_some();
            served.extend(copy);
            Step::Ok(is_served)
        })?;
        Ok(Page {
            after: page.after.map(<[u8]>::to_vec),
            served,
            withheld: reader.withheld,
        })
    }

    /// The copies of `served`, whose identities follow `first`: each has a
    /// publication of its own, on the payload it shares.
    fn copies(&self, served: Served, first: PublicationId) -> Step<Copies> {
        let mut copies = Copies::default();
        copies.rows.reserve_exact(served.len());
        copies.costs.references = References::new(served.len() as u64);
        for (index, (version, qos, rest)) in (0u64..).zip(served) {
            let sequence = first.sequence().get().checked_add(index).ok_or(FAILED)?;
            let id = PublicationId::new(
                first.incarnation(),
                first.epoch(),
                first.owner(),
                PublicationSeq::new(sequence),
            );
            let source = self.messages.get(&version).ok_or(FAILED)?;
            if self.messages.contains_key(&id) || source.held(version, &self.shared).is_none() {
                return Err(FAILED);
            }
            copies.costs.publication_bytes += source.own_bytes();
            copies.above_qos0 += u32::from(qos != Qos::AtMostOnce);
            copies.rows.push((id, qos, (version, rest)));
        }
        Ok(copies)
    }

    /// Makes `copies`, already charged, by `operation` for `session`, at the
    /// place `order_rev` of its work.
    fn queue(
        &mut self,
        copies: Copies,
        operation: OperationId,
        session: SessionId,
        order_rev: Revision,
    ) {
        let target = self.sessions.place(&session).expect("an active session");
        for (id, qos, of) in copies.rows {
            let source = self.messages.get(&of.0).expect("preflighted message");
            let mut copy = source.copy(id, operation, of, order_rev);
            copy.add_delivery(
                0,
                Delivery {
                    target,
                    packet_id: None,
                    stage: qos.into(),
                    retain: true,
                },
            );
            let payload = copy.shared_payload(id).expect("a copy shares its content");
            let content = self.shared.get_mut(&payload);
            let content = content.expect("preflighted content");
            content.holders += 1;
            let (number, holders) = (content.number, content.holders);
            self.note_count(number, holders);
            self.insert_message(id, copy);
            let delivery = DeliveryId {
                publication: id,
                index: 0,
            };
            self.obligations_by_target
                .change(&delivery)
                .get_or_insert_default(session)
                .insert(WorkCursor {
                    order_rev,
                    delivery,
                });
        }
    }

    /// The replay of `filter` to `session` ends, if one is under way: what it
    /// took of the memory of the messages.
    pub(crate) fn stop_replay(&mut self, session: SessionId, filter: &SharedBytes) -> u64 {
        if self.streams.len() == 0 {
            return 0;
        }
        let row = (session, filter.clone());
        self.streams.change(&row).stop(session, filter)
    }

    /// Whether a replay may be served to `session`.
    fn check_replay(&self, (session, revision): (SessionId, Revision)) -> Step<()> {
        self.active_session(session, revision)
            .map_err(CommitErr::Refused)?;
        if !self.validated {
            read::validate_retained(&self.tables(), ReadBudget::complete()).map_err(|_| FAILED)?;
        }
        Ok(())
    }

    /// A SUBSCRIBE and the retained messages it asks for, served as `ruled`,
    /// or as the policy and the settings of this run say.
    pub(crate) fn exec_subscribe(
        &mut self,
        recipe: &Recipe,
        ruled: Option<Step<Replay>>,
    ) -> Step<CommitFacts> {
        let command = recipe.replay_subscriptions().ok_or(FAILED)?;
        let observed = observed(recipe);
        let update = &command.update;
        let session = (update.session, update.session_revision);
        let changes = update.changes.as_slice();
        self.check_replay(session)?;
        let replay = ruled
            .unwrap_or_else(|| self.replay_of(command, observed, self.inline_replays, None))?;
        let owed = self.owed(update.session, changes)?;
        let routes = self.plan_routes(update.session, update.route_revision, changes)?;
        // A replay that ends, or starts again, first gives back its place.
        let ends = |filter: &SharedBytes| {
            let mut changes = changes.iter().zip(&owed);
            changes.any(|(change, owed)| {
                change.topic == *filter && (owed.is_some() || change.granted.is_none())
            })
        };
        let first = self.streams.first(update.session);
        let mut left = self.accounts;
        if first.is_some_and(|(_, filter)| ends(filter)) {
            left.publication_bytes -= self.streams.own_bytes(update.session);
        }
        let mut accounts = self
            .charged(left, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        let mut copies = Copies::default();
        let in_pages = matches!(replay, Replay::InPages);
        if let Replay::AtOnce { served, .. } = replay {
            copies = self.copies(served, command.first_publication)?;
            accounts = self
                .charged(accounts, copies.costs)
                .map_err(CommitErr::Refused)?;
        }
        self.next_revision()?;

        // --- Infallible mutation phase ---
        let revision = self.commit_revision();
        self.change_routes(update.session, routes);
        // Each filter in its turn: one that a later change removes, or asks
        // for again without a replay, keeps the last word. One asked for
        // again when no topic of it is left has nothing to serve.
        for (change, owed) in changes.iter().zip(owed) {
            if owed.is_some() && in_pages {
                let filter = text_of(&self.routes, change.topic.as_slice());
                let row = (update.session, filter);
                self.streams.change(&row).start(row.0, &row.1, revision);
            } else if owed.is_some() || change.granted.is_none() {
                self.stop_replay(update.session, &change.topic);
            }
        }
        self.accounts = accounts;
        let facts = CommitFacts::SubscriptionsChanged {
            session: update.session,
            route_revision: self.route_revision,
            replayed: copies.above_qos0,
            replayed_qos0: copies.rows.len() as u32 - copies.above_qos0,
            replay_order: if in_pages {
                ReplayOrder::Pages(revision)
            } else if copies.rows.is_empty() {
                ReplayOrder::None
            } else {
                ReplayOrder::Inline(revision)
            },
        };
        self.queue(copies, update.operation, session.0, revision);
        Ok(facts)
    }

    /// Serves the next page of the replay of one filter.
    pub(crate) fn exec_page(
        &mut self,
        command: &ReplayPage,
        ruled: Option<Step<Page>>,
    ) -> Step<CommitFacts> {
        let session = (command.session, command.session_revision);
        self.check_replay(session)?;
        let Page { served, after, .. } = ruled.unwrap_or_else(|| self.page_of(command, None))?;
        let copies = self.copies(served, command.first_publication)?;
        let mut left = self.accounts;
        left.publication_bytes -= self.streams.own_bytes(command.session);
        let mut costs = copies.costs;
        costs.publication_bytes += after.as_ref().map_or(0, Vec::len) as u64;
        let accounts = self
            .charged(left, Accounts::RECEIPT)
            .and_then(|accounts| self.charge_page(accounts, command, costs))
            .map_err(CommitErr::Refused)?;
        self.next_revision()?;

        // --- Infallible mutation phase ---
        self.accounts = accounts;
        let facts = CommitFacts::ReplayPageServed {
            session: command.session,
            served: copies.rows.len() as u32,
            replayed: copies.above_qos0,
            exhausted: after.is_none(),
        };
        let row = (command.session, command.filter.clone());
        self.streams.change(&row).go_on(row.0, &row.1, after);
        self.queue(
            copies,
            command.operation,
            command.session,
            command.expected_cutoff_rev,
        );
        Ok(facts)
    }

    /// Charges `costs`: the copies of a page, and how far it has come.
    ///
    /// A page of one message for a session that has no other copy is compared
    /// neither with the memory of the stored messages nor with their
    /// recipients: the messages that fill the store may be those which wait
    /// for the end of this replay, and refusing it would hold them for good.
    /// Any other page is refused as an admission is, and asked for again.
    fn charge_page(
        &self,
        accounts: Accounts,
        command: &ReplayPage,
        costs: Accounts,
    ) -> Result<Accounts, RejectReason> {
        self.charged(accounts, costs).or_else(|refusal| {
            if command.limit > 1 || self.has_a_copy(command.session) {
                return Err(refusal);
            }
            accounts.with(costs).map_err(RejectReason::CapacityExceeded)
        })
    }

    /// Whether `session` has a copy of a replay, expired or not.
    fn has_a_copy(&self, session: SessionId) -> bool {
        let Some(work) = self.obligations_by_target.get(&session) else {
            return false;
        };
        work.iter_after(None).any(|place| {
            let message = self.messages.get(&place.delivery.publication);
            message.is_some_and(|message| message.retained_version().is_some())
        })
    }
}
