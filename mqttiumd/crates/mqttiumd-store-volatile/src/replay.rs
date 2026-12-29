//! The retained messages served to new subscriptions, in pages.

use std::ops::Bound;

use mqttiumd_contract::capacity::{References, Resource};
use mqttiumd_contract::command::{Command, Recipe};
use mqttiumd_contract::ids::{
    DeliveryId, OperationId, PublicationId, PublicationSeq, Revision, SessionId,
};
use mqttiumd_contract::message_expiry::ExpiryState;
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::outcome::{CommitFacts, OpenedReplays, RejectReason};
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::pubsub::{GrantedSubscriptionChange, WorkCursor};
use mqttiumd_contract::replay_page::{self, ReplayPage};
use mqttiumd_contract::retained_trie::{Node, both};
use mqttiumd_contract::subscription_id::SubscriptionIds;
use mqttiumd_store_api::{
    Accounts, Applied, ReadBudget, ReadError, ReplayStreamRecord, UnknownCause, identifiers_bytes,
};

use crate::messages::{Delivery, Message};
use crate::{CommitErr, Ruling, Step, VolatileStore, delivery_holds, read, text_of};

const FAILED: CommitErr = CommitErr::Refused(RejectReason::PreconditionFailed);

/// A replay under way: its session, its cut-off and the change of its SUBSCRIBE
/// that opened it. They are served in this order.
pub(crate) type StreamKey = (SessionId, Revision, u8);

/// The replays under way.
#[derive(Debug, Default)]
pub(crate) struct Streams(OrderedMap<StreamKey, ReplayStreamRecord>);

impl Streams {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn rows(&self) -> &OrderedMap<StreamKey, ReplayStreamRecord> {
        &self.0
    }

    /// Those of `session`, in the order they are served. Only the first may
    /// have gone on from its beginning.
    fn of(&self, session: SessionId) -> impl Iterator<Item = (StreamKey, &ReplayStreamRecord)> {
        let from = (session, Revision::new(0), 0);
        let rows = (!self.0.is_empty()).then(|| self.0.from(Bound::Included(&from)));
        (rows.into_iter().flatten())
            .take_while(move |((of, ..), _)| *of == session)
            .map(|(key, row)| (*key, row))
    }

    /// The cut-off of the oldest replay of `session`. The messages committed
    /// after it wait for its end.
    #[inline]
    pub(crate) fn frontier(&self, session: SessionId) -> Option<Revision> {
        self.of(session).next().map(|((_, cutoff, _), _)| cutoff)
    }

    /// What the replays of `session` take of the memory of the messages.
    pub(crate) fn own_bytes(&self, session: SessionId) -> u64 {
        let first = self.of(session).next();
        first.map_or(0, |(_, row)| row.own_bytes())
    }

    pub(crate) fn insert(&mut self, key: StreamKey, row: ReplayStreamRecord) {
        self.0.insert(key, row);
    }
}

/// What a page serves.
pub(crate) struct Page {
    /// The retained messages, in the order it numbers its copies.
    pub served: Vec<PublicationId>,
    /// The last node of the topic tree it visited; None when none is left.
    pub after: Option<Vec<u8>>,
}

/// The copies a replay makes, before it makes them.
#[derive(Default)]
struct Copies {
    /// The copy, the retained message it is of and its QoS.
    rows: Vec<(PublicationId, PublicationId, Qos)>,
    /// That of the subscription, which each of them has.
    ids: Option<SubscriptionIds>,
    costs: Accounts,
    above_qos0: u32,
}

impl VolatileStore {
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

    /// What the access policy of this run decides of `recipe`, a command not
    /// settled yet, or why nothing says it. The log asks before it writes, and
    /// its frame says it: a recovery has neither the policy, nor a purge under
    /// way, nor the values that have left since. The command then reads nothing
    /// of the file: one that could not would be in the log and not in the state.
    pub(crate) fn ruling(&mut self, recipe: &Recipe) -> Result<Ruling, UnknownCause> {
        let ruling = if self.fenced_by_purge(recipe)? {
            Ruling::Fenced
        } else if let Recipe::ReplayPage(page) = recipe {
            Ruling::Page(self.page_of(page))
        } else {
            Ruling::AsIs
        };
        self.bring_back(ruling.served())
            .map_err(UnknownCause::Read)?;
        Ok(ruling)
    }

    /// Runs again a command as a frame of the log says that it ran: a page
    /// served `page`, or was refused. None if it did not run so on this state.
    pub(crate) fn apply_framed(
        &mut self,
        command: &Command,
        page: Option<Page>,
    ) -> Result<Option<Applied>, ReadError> {
        let ruling = match (command.recipe.get(), page) {
            (Recipe::ReplayPage(_), page) => Ruling::Page(page.ok_or(FAILED)),
            (_, None) => Ruling::AsIs,
            (_, Some(_)) => return Ok(None),
        };
        let served = ruling.served();
        let is_retained = |id| self.messages.get(id).is_some_and(Message::retain);
        if !served.iter().all(is_retained) {
            return Ok(None);
        }
        self.bring_back(served)?;
        Ok(Some(self.apply_ruled(command, ruling)))
    }

    /// The changes that open a replay, as `OpenedReplays` has them. A session
    /// is owed nothing of a filter that no retained message matches.
    fn opened(&self, session: SessionId, changes: &[GrantedSubscriptionChange]) -> Step<u8> {
        let owed = self.owed(session, changes)?;
        let opened = (0..)
            .zip(changes.iter().zip(owed))
            .map(|(at, (change, owed))| {
                let walk = || self.retained.walk(change.topic.as_slice(), None);
                u8::from(owed.is_some() && replay_page::opens(walk())) << at
            });
        Ok(opened.fold(0, |all, one| all | one))
    }

    /// The replay that `command` goes on with: the first of its session.
    fn stream_of(&self, command: &ReplayPage) -> Step<&ReplayStreamRecord> {
        let key = (command.session, command.cutoff, command.change);
        let first = self.streams.of(command.session).next();
        let first = first.filter(|(first, _)| *first == key);
        first.map(|(_, row)| row).ok_or(FAILED)
    }

    /// What `command` serves of the replay it goes on with, under the rights in
    /// force now and at the hour it gives: what was retained at its cut-off,
    /// the value that a topic has still or the one that it had.
    ///
    /// The log names it, and where the page stops: a recovery has neither the
    /// policy nor the values that have left since (`KeptValues`).
    pub(crate) fn page_of(&self, command: &ReplayPage) -> Step<Page> {
        let stream = self.stream_of(command)?;
        let session = self.sessions.get(&command.session).ok_or(FAILED)?;
        let client = session.client_id.as_slice();
        let owner = session.owner.as_ref().map(SharedBytes::as_slice);
        let policy = self.access.0.as_deref();
        let (filter, after) = (stream.filter.as_slice(), stream.after_topic.as_deref());
        let retained = self.retained.walk(filter, after);
        let kept = self.kept.by_topic().walk(filter, after);
        let walk = both(retained, kept).map(|(path, present, ends)| {
            let present = present.filter(|value| value.stored_rev <= command.cutoff);
            let past = || self.kept.at(ends?, command.cutoff);
            Node {
                path,
                value: present.or_else(past),
            }
        });
        let page = replay_page::page(walk, command.limit, |topic, value| {
            // The subscriber may read it, and its producer still write it.
            if stream.options.no_local() && value.producer_client_id.as_slice() == client
                || policy.is_some_and(|policy| {
                    let producer = value.producer_owner.as_deref();
                    !policy.can_read(owner, client, topic)
                        || !policy.can_write(producer, &value.producer_client_id, topic)
                })
            {
                return Ok(false);
            }
            let message = self.messages.get(&value.publication).ok_or(FAILED)?;
            let expiry = message.expiry();
            Step::Ok(
                expiry.is_none_or(|expiry| expiry.state(command.observed) != ExpiryState::Expired),
            )
        })?;
        Ok(Page {
            served: (page.served.iter())
                .map(|(_, value)| value.publication)
                .collect(),
            after: page.after.map(<[u8]>::to_vec),
        })
    }

    /// The copies of `served`, whose identities follow `first`: each has a
    /// publication of its own, on the payload it shares.
    fn copies(
        &self,
        served: &[PublicationId],
        first: PublicationId,
        stream: &ReplayStreamRecord,
    ) -> Step<Copies> {
        let mut copies = Copies {
            ids: stream.identifier.map(SubscriptionIds::one),
            ..Copies::default()
        };
        let of_ids = |ids: &SubscriptionIds| identifiers_bytes(ids.as_block().len());
        let of_ids = copies.ids.as_ref().map_or(0, of_ids);
        copies.rows.reserve_exact(served.len());
        copies.costs.references = References::new(served.len() as u64);
        for (index, &version) in (0u64..).zip(served) {
            let sequence = first.sequence().get().checked_add(index).ok_or(FAILED)?;
            let id = PublicationId::new(
                first.incarnation(),
                first.epoch(),
                first.owner(),
                PublicationSeq::new(sequence),
            );
            let source = self.messages.get(&version).ok_or(FAILED)?;
            let held = source.held(version, &self.shared).ok_or(FAILED)?;
            if self.messages.contains_key(&id) {
                return Err(FAILED);
            }
            if held.holders == 0 {
                // A kept value alone has it, which counts apart.
                let more = delivery_holds(u64::from(held.length), true);
                copies.costs.payloads += more.payloads;
                copies.costs.payload_bytes = (copies.costs.payload_bytes)
                    .checked_add(more.payload_bytes)
                    .ok_or(FAILED)?;
            }
            let unread = UnknownCause::Read(ReadError::Unavailable);
            let qos = source.rest().ok_or(unread)?.qos.min(stream.qos);
            copies.costs.publication_bytes += source.own_bytes() + of_ids;
            copies.above_qos0 += u32::from(qos != Qos::AtMostOnce);
            copies.rows.push((id, version, qos));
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
        for (id, version, qos) in copies.rows {
            let source = self.messages.get(&version);
            let copy = source.and_then(|source| source.copy(id, operation, version, order_rev));
            let mut copy = copy.expect("preflighted message");
            copy.add_delivery(
                0,
                Delivery {
                    target,
                    packet_id: None,
                    stage: qos.into(),
                    retain: true,
                },
            );
            copy.set_identifiers(0, copies.ids.clone());
            let payload = copy.shared_payload(id).expect("a copy shares its content");
            let content = self.shared.get_mut(&payload);
            let content = content.expect("preflighted content");
            content.holders += 1;
            let (number, references) = (content.number, content.held().references());
            self.note_count(number, references);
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

    /// The replay `key` ends, if it is under way, and gives back its place.
    fn end_replay(&mut self, key: StreamKey) {
        if let Some(row) = self.streams.change(&key).0.remove(&key) {
            self.accounts.publication_bytes -= row.own_bytes();
            let (session, cutoff, _) = key;
            if self
                .streams
                .of(session)
                .all(|((_, other, _), _)| other != cutoff)
            {
                self.kept.unwritten().close(cutoff);
            }
        }
    }

    /// The replays of `session` end, those of `filter` alone if there is one.
    pub(crate) fn end_replays(&mut self, session: SessionId, filter: Option<&SharedBytes>) {
        if self.streams.len() == 0 {
            return;
        }
        let ended = |row: &ReplayStreamRecord| filter.is_none_or(|filter| row.filter == *filter);
        let all = self.streams.of(session).filter(|(_, row)| ended(row));
        let ended: Vec<StreamKey> = all.map(|(key, _)| key).collect();
        for key in ended {
            self.end_replay(key);
        }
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

    /// A change of the subscriptions of `session`. It opens the replays of the
    /// retained messages that it is owed, from its own commit. One under way
    /// ends with its subscription alone.
    pub(crate) fn exec_route_updates(
        &mut self,
        session: SessionId,
        revision: Revision,
        route_revision: Revision,
        changes: &[GrantedSubscriptionChange],
    ) -> Step<CommitFacts> {
        self.check_replay((session, revision))?;
        let opened = self.opened(session, changes)?;
        let (all, own) = (self.streams.len(), self.streams.of(session).count());
        let more = opened.count_ones() as usize;
        if more > 0
            && (all + more > self.limits.max_subscriptions
                || own + more > self.limits.max_subscriptions_per_session)
        {
            let full = RejectReason::CapacityExceeded(Resource::References);
            return Err(CommitErr::Refused(full));
        }
        let plan = self.plan_routes(session, route_revision, changes)?;
        let accounts = self
            .charged(self.accounts, Accounts::RECEIPT)
            .map_err(CommitErr::Refused)?;
        self.next_revision()?;

        // --- Infallible mutation phase ---
        let cutoff = self.commit_revision();
        self.accounts = accounts;
        self.change_routes(session, plan);
        // Each in its turn: one that a later change removes ends.
        for (at, change) in (0u8..).zip(changes) {
            match change.granted {
                None => self.end_replays(session, Some(&change.topic)),
                Some(qos) if opened & 1 << at != 0 => {
                    let row = ReplayStreamRecord {
                        filter: text_of(&self.routes, change.topic.as_slice()),
                        qos,
                        options: change.options,
                        identifier: change.identifier,
                        after_topic: None,
                    };
                    let key = (session, cutoff, at);
                    self.streams.change(&key).insert(key, row);
                    self.kept.unwritten().open(cutoff);
                }
                Some(_) => {}
            }
        }
        let opened = OpenedReplays {
            cutoff,
            changes: opened,
        };
        Ok(CommitFacts::SubscriptionsChanged {
            session,
            route_revision: self.route_revision,
            replays: Some(opened).filter(|opened| opened.changes != 0),
        })
    }

    /// Serves the next page of a replay, as `ruled`.
    pub(crate) fn exec_page(
        &mut self,
        command: &ReplayPage,
        ruled: Option<Step<Page>>,
    ) -> Step<CommitFacts> {
        let session = (command.session, command.session_revision);
        self.check_replay(session)?;
        let Page { served, after } = ruled.unwrap_or_else(|| self.page_of(command))?;
        let stream = self.stream_of(command)?;
        let copies = self.copies(&served, command.first_publication, stream)?;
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
        let facts = CommitFacts::ReplayPageServed {
            session: command.session,
            served: copies.rows.len() as u32,
            replayed: copies.above_qos0,
            exhausted: after.is_none(),
        };
        let key = (command.session, command.cutoff, command.change);
        if after.is_none() {
            self.end_replay(key);
        } else if let Some(row) = self.streams.change(&key).0.get_mut(&key) {
            row.after_topic = after;
        }
        self.accounts = accounts;
        self.queue(copies, command.operation, command.session, command.cutoff);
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

    /// Whether `session`, which has a replay under way, has a copy of one,
    /// expired or not. The copies come before the messages that wait for it.
    fn has_a_copy(&self, session: SessionId) -> bool {
        let Some(work) = self.obligations_by_target.get(&session) else {
            return false;
        };
        let last = self.streams.frontier(session);
        let mut places = (work.iter_after(None)).take_while(|place| Some(place.order_rev) <= last);
        places.any(|place| {
            let message = self.messages.get(&place.delivery.publication);
            message.is_some_and(|message| message.retained_version().is_some())
        })
    }
}
