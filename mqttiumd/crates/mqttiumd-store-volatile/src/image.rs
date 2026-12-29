//! The state an image of the log is written from: what the store held at one
//! revision, which it shares and does not copy.
//!
//! The store shares it between two commands and goes on; another thread
//! reads it. A part of a table is copied when the store first changes it
//! meanwhile (`flat_map::shared`, `ordered_map`).

use std::collections::BTreeMap;
use std::ops::Deref;

use mqttiumd_contract::flat_map::shared::{View, Walk};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::subscription_id::SubscriptionIds;
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::changes::Taken;
use mqttiumd_store_api::{
    InboundRecord, KeptRecord, ObligationRecord, OpenReceipts, OperationRecord, OutboundRecord,
    PayloadRecord, PublicationRecord, ReadBudget, ReadError, ReplayStreamRecord, RetainedRecord,
    RouteTarget, SessionRecord,
};
use mqttiumd_store_sqlite::{ChangedRows, OpenError, StaleRow, StateMeta, StateRows, Written};

use crate::changes::StateChanges;
use crate::messages::{Claims, Delivery, Message, Messages, SharedContents, contents, deliveries};
use crate::read::{self, StateTables};
use crate::replay::StreamKey;
use crate::tables::{OperationsView, RouteTargets, SessionsView, wanted_rows};
use crate::{VOperation, VolatileStore};

/// The tables of a store at one revision, to read.
pub(crate) struct StateView {
    meta: StateMeta,
    sessions: SessionsView,
    wills: OrderedMap<OperationId, WillIntent>,
    routes: OrderedMap<SharedBytes, RouteTargets>,
    streams: OrderedMap<StreamKey, ReplayStreamRecord>,
    kept: OrderedMap<Revision, KeptRecord>,
    operations: OperationsView<VOperation>,
    fences: OrderedMap<OperationId, ()>,
    receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    retained: RetainedTrie<RetainedRecord>,
    pub(crate) messages: View<Messages>,
    pub(crate) shared: View<SharedContents>,
    claims: View<Claims>,
    inbound: OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
    /// Whether each content has its check (`VolatileStore::check_of`).
    checked: bool,
    /// What the file lacks of it, if it holds the state these follow.
    changes: Option<StateChanges>,
}

impl VolatileStore {
    /// The state as it is now, for its file: the changes that follow start
    /// from it.
    pub(crate) fn share_for_file(&mut self) -> StateView {
        let changes = self.take_changes();
        let state = self.share_state();
        self.settle();
        StateView { changes, ..state }
    }

    /// What the parts of the tables hold is what the file is given: only those
    /// that change from now on are walked for the next checkpoint. To call once
    /// the state is shared.
    pub(crate) fn settle(&mut self) {
        self.sessions.unwritten().settle();
        self.operations.unwritten().settle();
        self.messages.unwritten().settle();
        self.shared.settle();
    }

    /// The state as it is now. No message, session or receipt is copied (the
    /// receipt frontiers are, 64 at most), and nothing can fail.
    pub(crate) fn share_state(&mut self) -> StateView {
        StateView {
            changes: None,
            checked: self.follows_file,
            meta: StateMeta {
                ledger: self.ledger,
                collected_through: self.collected_through,
                revision: self.revision,
                limits: self.limits,
                accounts: self.accounts,
                next_session: self.next_session,
                session_clock: self.session_clock,
                route_revision: self.route_revision,
            },
            sessions: self.sessions.unwritten().share(),
            wills: self.wills.rows().clone(),
            routes: (*self.routes).clone(),
            streams: self.streams.rows().clone(),
            kept: self.kept.rows().clone(),
            operations: self.operations.unwritten().share(),
            fences: (*self.fences).clone(),
            receipt_frontiers: self.receipt_frontiers.clone(),
            retained: (*self.retained).clone(),
            messages: self.messages.unwritten().share(),
            shared: self.shared.share(),
            claims: self.claims.unwritten().share(),
            inbound: (*self.inbound).clone(),
        }
    }

    /// The state as it is now, to read without a copy, or why an opening of
    /// its image would refuse it.
    pub fn rows(&mut self) -> Result<impl StateRows, ReadError> {
        let state = Box::new(self.share_state());
        state.check()?;
        Ok(Rows {
            state,
            lacking: false,
        })
    }
}

impl StateView {
    /// Whether an opening of this state would accept it
    /// ([`read::check_state`]): one that none would is not written.
    pub(crate) fn check(&self) -> Result<(), ReadError> {
        let longest = ReadBudget::complete();
        let mut open_receipts = OpenReceipts::default();
        for receipt in self.operations.values() {
            let length = receipt.canonical_len as usize;
            longest.check_field(length)?;
            if receipt.recipe.is_open_will() {
                open_receipts = open_receipts.and(length);
            }
        }
        read::check_state(&StateTables {
            ledger: &self.meta.ledger,
            revision: self.meta.revision,
            next_session: self.meta.next_session,
            session_clock: self.meta.session_clock.as_ref(),
            accounts: &self.meta.accounts,
            sessions: self.sessions.rows(&self.sessions.places()),
            wills: &self.wills,
            routes: &self.routes,
            streams: &self.streams,
            kept: &self.kept,
            receipts: self.operations.len + self.fences.len(),
            open_receipts,
            receipt_frontiers: &self.receipt_frontiers,
            retained: &self.retained,
            messages: &self.messages,
            shared: &self.shared,
            claims: &self.claims,
            inbound: &self.inbound,
        })
    }

    /// Every row.
    pub(crate) fn all(&self) -> Rows<&Self> {
        Rows {
            state: self,
            lacking: false,
        }
    }

    /// The rows that the file lacks.
    pub(crate) fn lacking(&self) -> Option<Rows<&Self>> {
        self.changes.as_ref().map(|_| Rows {
            state: self,
            lacking: true,
        })
    }

    /// Whether the parts that changed have every row that the file lacks.
    pub(crate) fn walks_every_change(&self) -> bool {
        let Some(changes) = &self.changes else {
            return true;
        };
        let rows = |walk| {
            let sessions = self.sessions.iter_of(walk);
            let messages = self.messages.iter_of(walk);
            let contents = contents(&self.messages, &self.shared, walk);
            let copies = deliveries(&self.messages, walk);
            let operations = match walk {
                Walk::All => self.operations.iter_ordered(),
                Walk::Changed => self.operations.wanted(&changes.operations),
            };
            let operations = operations.iter();
            [
                (sessions.filter(|(id, _)| changes.sessions.wants(id))).count(),
                (messages.filter(|(id, _)| changes.publications.wants(id))).count(),
                (contents.filter(|(_, held)| held.number > changes.since)).count(),
                (copies.filter(|(id, _, copy)| {
                    changes.obligations.wants(id)
                        || copy.packet_id.is_some() && changes.claims.wants(id)
                }))
                .count(),
                (operations.filter(|(id, _)| changes.operations.wants(id))).count(),
            ]
        };
        rows(Walk::All) == rows(Walk::Changed)
    }

    /// Whether the file lacked the message `id`.
    pub(crate) fn lacked(&self, id: &PublicationId) -> bool {
        let changes = self.changes.as_ref().expect("a state shared for its file");
        changes.publications.wants(id)
    }

    /// The rows that the file lacks, when that is less to write than every
    /// row.
    pub(crate) fn changed(&self) -> Option<Rows<&Self>> {
        let changes = self.changes.as_ref()?;
        let rows = self.sessions.len()
            + self.wills.len()
            + self.routes.len()
            + self.streams.len()
            + self.kept.len()
            + self.operations.len
            + self.fences.len()
            + self.messages.len()
            + self.inbound.len();
        // A retained message and a delivery are a reference each.
        let accounts = &self.meta.accounts;
        let held = accounts.payloads.saturating_add(accounts.references.get());
        let rows = (rows as u64).saturating_add(held);
        self.lacking().filter(|_| (changes.noted() as u64) < rows)
    }
}

/// The rows of a state, or those of them that its file lacks.
#[derive(Debug)]
pub(crate) struct Rows<S> {
    state: S,
    lacking: bool,
}

impl<S: Deref<Target = StateView>> Rows<S> {
    /// What the file lacks. None: every row is given.
    fn changes(&self) -> Option<&StateChanges> {
        self.state.changes.as_ref().filter(|_| self.lacking)
    }

    /// The parts of the tables where the rows to give are.
    fn walk(&self) -> Walk {
        self.changes().map_or(Walk::All, |_| Walk::Changed)
    }
}

/// Whether a row is one to write: any, or one that the changes want.
fn wanted<K: Ord + Clone>(changes: Option<&Taken<K>>, key: &K) -> bool {
    changes.is_none_or(|changes| changes.wants(key))
}

impl<S: Deref<Target = StateView>> StateRows for Rows<S> {
    fn meta(&self) -> StateMeta {
        self.state.meta
    }

    fn sessions(&self, mut write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.sessions);
        let sessions = &self.state.sessions;
        let mut rows: Vec<_> = (sessions.iter_of(self.walk()))
            .filter(|(id, _)| wanted(changes, id))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        (rows.into_iter()).try_for_each(|(id, row)| write(id, &sessions.record(id, row)))
    }

    fn wills(&self, mut write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.wills);
        let mut rows = wanted_rows(changes, &self.state.wills);
        rows.try_for_each(|(id, intent)| write(*id, intent))
    }

    fn routes(&self, mut write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.routes);
        let mut rows = wanted_rows(changes, &self.state.routes);
        rows.try_for_each(|(topic, targets)| {
            let topic = topic.as_slice();
            (targets.iter().enumerate()).try_for_each(|(at, target)| write(topic, at, target))
        })
    }

    fn operations(
        &self,
        mut write: impl FnMut(OperationId, &OperationRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.operations);
        let operations = &self.state.operations;
        let rows = match changes {
            Some(changes) => operations.wanted(changes),
            None => operations.iter_ordered(),
        };
        rows.into_iter().try_for_each(|(id, row)| {
            let record = OperationRecord {
                recipe: row.recipe.to_canonical_vec(),
                decision: row.decision,
            };
            write(id, &record)
        })
    }

    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.fences);
        let rows = wanted_rows(changes, &self.state.fences);
        rows.map(|(id, ())| *id).try_for_each(write)
    }

    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written {
        self.state.receipt_frontiers.values().try_for_each(write)
    }

    fn publications(
        &self,
        mut write: impl FnMut(PublicationId, &PublicationRecord, Option<u64>) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.publications);
        let state = &*self.state;
        let messages = state.messages.iter_of(self.walk());
        let mut rows: Vec<_> = messages.filter(|(id, _)| wanted(changes, id)).collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        rows.into_iter().try_for_each(|(id, row)| {
            // The file has those whose rest is not in memory.
            let rest = row.rest().ok_or(OpenError::Corrupt)?;
            let content = row.held(id, &state.shared).map(|held| held.number);
            write(id, &row.record(id, rest), content)
        })
    }

    fn retained(&self, mut write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        // The tree has them by level, which is nearly the order of the bytes.
        let changes = self.changes().map(|changes| &changes.retained);
        let mut rows: Vec<_> = (self.state.retained.iter())
            .filter(|(_, row)| {
                // The text of its message, which it shares.
                let message = self.state.messages.get(&row.publication);
                changes.is_none_or(|changes| {
                    (message.and_then(Message::topic)).is_some_and(|topic| changes.wants(topic))
                })
            })
            .collect();
        rows.sort_by_key(|(topic, _)| *topic);
        (rows.into_iter()).try_for_each(|(topic, record)| write(topic, record))
    }

    fn kept(&self, mut write: impl FnMut(Revision, &KeptRecord) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.kept);
        let mut rows = wanted_rows(changes, &self.state.kept);
        rows.try_for_each(|(end, row)| write(*end, row))
    }

    fn payloads(
        &self,
        mut write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written,
    ) -> Written {
        // One that the file holds never changes but in the count of those
        // that hold it (`counted`).
        let since = self.since();
        let mut rows: Vec<_> = contents(&self.state.messages, &self.state.shared, self.walk())
            .filter(|(_, held)| held.number > since)
            .collect();
        rows.sort_unstable_by_key(|(_, held)| held.number);
        rows.into_iter().try_for_each(|(id, held)| {
            // The file has what the store holds no longer.
            let (Some(id), Some(bytes)) = (id, held.bytes.cloned()) else {
                return Err(OpenError::Corrupt);
            };
            let references = held.references();
            let record = if self.state.checked {
                let check = held.check;
                PayloadRecord {
                    bytes,
                    references,
                    check,
                }
            } else {
                PayloadRecord::new(bytes, references)
            };
            write(held.number, id, &record)
        })
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord, Option<&SubscriptionIds>) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.obligations);
        (self.deliveries(changes).into_iter()).try_for_each(|(id, message, delivery)| {
            let session = self.state.sessions.at(delivery.target);
            let session = session.ok_or(OpenError::Corrupt)?;
            let ids = message.identifiers(id.index);
            write(id, &message.obligation(delivery, session), ids)
        })
    }

    fn replay_streams(
        &self,
        mut write: impl FnMut(SessionId, Revision, u8, &ReplayStreamRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.streams);
        let mut rows = wanted_rows(changes, &self.state.streams);
        rows.try_for_each(|((session, cutoff, change), stream)| {
            write(*session, *cutoff, *change, stream)
        })
    }

    fn outbound(&self, mut write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.claims);
        let claims = &self.state.claims;
        (self.deliveries(changes).into_iter())
            .filter(|(.., delivery)| delivery.packet_id.is_some())
            .try_for_each(|(id, message, delivery)| {
                let session = self.state.sessions.at(delivery.target);
                let session = session.ok_or(OpenError::Corrupt)?;
                let claim = message.claim(id, delivery, claims, session);
                write(id, &claim.ok_or(OpenError::Corrupt)?)
            })
    }

    fn inbound(
        &self,
        mut write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.inbound);
        let mut rows = wanted_rows(changes, &self.state.inbound);
        rows.try_for_each(|((session, packet), record)| write(*session, *packet, record))
    }
}

impl<S: Deref<Target = StateView>> ChangedRows for Rows<S> {
    fn since(&self) -> u64 {
        self.changes().map_or(0, |changes| changes.since)
    }

    fn stale(&self, mut delete: impl FnMut(StaleRow<'_>) -> Written) -> Written {
        let Some(changes) = self.changes() else {
            return Ok(());
        };
        let mut each = |row| delete(row);
        changes
            .sessions
            .noted()
            .iter()
            .try_for_each(|id| each(StaleRow::Session(*id)))?;
        changes
            .wills
            .noted()
            .iter()
            .try_for_each(|id| each(StaleRow::Will(*id)))?;
        let filters = changes.routes.noted().iter();
        (filters.map(|filter| StaleRow::Routes(filter.as_slice()))).try_for_each(&mut each)?;
        let operations = changes.operations.noted().iter();
        operations
            .map(|id| StaleRow::Operation(*id))
            .try_for_each(&mut each)?;
        changes
            .fences
            .noted()
            .iter()
            .try_for_each(|id| each(StaleRow::Fence(*id)))?;
        let topics = changes.retained.noted().iter();
        (topics.map(|topic| StaleRow::Retained(topic.as_slice()))).try_for_each(&mut each)?;
        let publications = changes.publications.noted().iter();
        publications
            .map(|id| StaleRow::Publication(*id))
            .try_for_each(&mut each)?;
        let obligations = changes.obligations.noted().iter();
        obligations
            .map(|id| StaleRow::Obligation(*id))
            .try_for_each(&mut each)?;
        let claims = changes.claims.noted().iter();
        (claims.map(|id| StaleRow::Claim(*id))).try_for_each(&mut each)?;
        let streams = changes.streams.noted().iter();
        (streams.map(|&(session, cutoff, change)| StaleRow::ReplayStream(session, cutoff, change)))
            .try_for_each(&mut each)?;
        let kept = changes.kept.noted().iter();
        (kept.map(|end| StaleRow::Kept(*end))).try_for_each(&mut each)?;
        let inbound = changes.inbound.noted().iter();
        (inbound.map(|(session, packet)| StaleRow::Inbound(*session, *packet)))
            .try_for_each(&mut each)?;
        (changes.counts.iter())
            .filter(|(_, holders)| **holders == 0)
            .try_for_each(|(number, _)| each(StaleRow::Payload(*number)))
    }

    fn counted(&self, mut count: impl FnMut(u64, u64) -> Written) -> Written {
        self.changes().map_or(Ok(()), |changes| {
            (changes.counts.iter())
                .filter(|(_, holders)| **holders != 0)
                .try_for_each(|(number, holders)| count(*number, *holders))
        })
    }
}

impl<S: Deref<Target = StateView>> Rows<S> {
    /// The deliveries that `changes` want, in order.
    fn deliveries(
        &self,
        changes: Option<&Taken<DeliveryId>>,
    ) -> Vec<(DeliveryId, &Message, &Delivery)> {
        let mut rows: Vec<_> = deliveries(&self.state.messages, self.walk())
            .filter(|(id, ..)| wanted(changes, id))
            .collect();
        rows.sort_unstable_by_key(|(id, ..)| *id);
        rows
    }
}

#[cfg(test)]
mod tests;
