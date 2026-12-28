//! The state an image of the log is written from: what the store held at one
//! revision, which it shares and does not copy.
//!
//! The store shares it between two commands and goes on; another thread
//! reads it. A part of a table is copied when the store first changes it
//! meanwhile (`flat_map::shared`, `ordered_map`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

use mqttiumd_contract::flat_map::shared::View;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, SessionId,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::changes::Taken;
use mqttiumd_store_api::{
    InboundRecord, ObligationRecord, OpenReceipts, OperationRecord, OutboundRecord, PayloadRecord,
    PublicationRecord, ReadBudget, ReadError, ReplayStreamRecord, RetainedRecord, RouteTarget,
    SessionRecord,
};
use mqttiumd_store_sqlite::{ChangedRows, OpenError, StaleRow, StateMeta, StateRows, Written};

use crate::changes::StateChanges;
use crate::messages::{Claims, Delivery, Message, Messages, SharedContents, contents, deliveries};
use crate::read::{self, StateTables};
use crate::tables::{OperationsView, RouteTargets, SessionsView};
use crate::{VOperation, VolatileStore};

/// The tables of a store at one revision, to read.
pub(crate) struct StateView {
    meta: StateMeta,
    sessions: SessionsView,
    wills: OrderedMap<OperationId, WillIntent>,
    routes: OrderedMap<SharedBytes, RouteTargets>,
    streams: OrderedMap<(SessionId, SharedBytes), ReplayStreamRecord>,
    operations: OperationsView<VOperation>,
    fences: OrderedMap<OperationId, ()>,
    receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    retained: RetainedTrie<RetainedRecord>,
    pub(crate) messages: View<Messages>,
    pub(crate) shared: View<SharedContents>,
    claims: View<Claims>,
    inbound: OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
    /// What the file lacks of it, if it holds the state these follow.
    changes: Option<StateChanges>,
}

impl VolatileStore {
    /// The state as it is now, for its file: the changes that follow start
    /// from it.
    pub(crate) fn share_for_file(&mut self) -> StateView {
        let changes = self.take_changes();
        StateView {
            changes,
            ..self.share_state()
        }
    }

    /// The state as it is now. No message, session or receipt is copied (the
    /// receipt frontiers are, 64 at most), and nothing can fail.
    pub(crate) fn share_state(&mut self) -> StateView {
        StateView {
            changes: None,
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
            operations: self.operations.unwritten().share(),
            fences: (*self.fences).clone(),
            receipt_frontiers: self.receipt_frontiers.clone(),
            retained: (*self.retained).clone(),
            messages: self.messages.unwritten().share(),
            shared: self.shared.unwritten().share(),
            claims: self.claims.share(),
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
            receipts: self.operations.len + self.fences.len(),
            open_receipts,
            receipt_frontiers: &self.receipt_frontiers,
            retained: &self.retained,
            messages: &self.messages,
            shared: &self.shared,
            claims: &self.claims,
            inbound: self.inbound.len(),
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

    /// The numbers of the contents that the file lacks.
    pub(crate) fn new_contents(&self) -> &Taken<u64> {
        let changes = self.changes.as_ref().expect("a state shared for its file");
        &changes.payloads
    }

    /// The rows that the file lacks, when that is less to write than every
    /// row.
    pub(crate) fn changed(&self) -> Option<Rows<&Self>> {
        let changes = self.changes.as_ref()?;
        let rows = self.sessions.len()
            + self.wills.len()
            + self.routes.len()
            + self.streams.len()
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
        let mut rows: Vec<_> = (sessions.iter())
            .filter(|(id, _)| wanted(changes, id))
            .collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        (rows.into_iter()).try_for_each(|(id, row)| write(id, &sessions.record(id, row)))
    }

    fn wills(&self, mut write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.wills);
        (self.state.wills.iter())
            .filter(|(id, _)| wanted(changes, id))
            .try_for_each(|(id, intent)| write(*id, intent))
    }

    fn routes(&self, mut write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.routes);
        (self.state.routes.iter())
            .filter(|(topic, _)| wanted(changes, topic))
            .try_for_each(|(topic, targets)| {
                let topic = topic.as_slice();
                (targets.iter().enumerate()).try_for_each(|(at, target)| write(topic, at, target))
            })
    }

    fn operations(
        &self,
        mut write: impl FnMut(OperationId, &OperationRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.operations);
        let rows = self.state.operations.iter_ordered().into_iter();
        let mut rows = rows.filter(|(id, _)| wanted(changes, id));
        rows.try_for_each(|(id, row)| {
            let record = OperationRecord {
                recipe: row.recipe.to_canonical_vec(),
                decision: row.decision,
            };
            write(id, &record)
        })
    }

    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.fences);
        let ids = self.state.fences.keys().copied();
        ids.filter(|id| wanted(changes, id)).try_for_each(write)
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
        let messages = state.messages.iter();
        let mut rows: Vec<_> = messages.filter(|(id, _)| wanted(changes, id)).collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        rows.into_iter().try_for_each(|(id, row)| {
            let content = row.held(id, &state.shared).map(|held| held.number);
            write(id, &row.record(id), content)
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
                    message.is_some_and(|message| changes.wants(&message.topic))
                })
            })
            .collect();
        rows.sort_by_key(|(topic, _)| *topic);
        (rows.into_iter()).try_for_each(|(topic, record)| write(topic, record))
    }

    fn payloads(
        &self,
        mut write: impl FnMut(u64, PayloadId, &PayloadRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.payloads);
        // One that the file holds never changes but in the count of those
        // that hold it (`counted`).
        let mut rows: Vec<_> = contents(&self.state.messages, &self.state.shared)
            .filter(|(_, held)| changes.is_none_or(|changes| changes.is_past(&held.number)))
            .collect();
        rows.sort_unstable_by_key(|(_, held)| held.number);
        rows.into_iter().try_for_each(|(id, held)| {
            // The file has what the store holds no longer.
            let bytes = held.content.held().ok_or(OpenError::Corrupt)?.clone();
            let references = held.holders;
            write(held.number, id, &PayloadRecord { bytes, references })
        })
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.deliveries);
        (self.deliveries(changes).into_iter()).try_for_each(|(id, message, delivery)| {
            let session = self.state.sessions.at(delivery.target);
            let session = session.ok_or(OpenError::Corrupt)?;
            write(id, &message.obligation(delivery, session))
        })
    }

    fn replay_streams(
        &self,
        mut write: impl FnMut(SessionId, &[u8], &ReplayStreamRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.streams);
        (self.state.streams.iter())
            .filter(|(key, _)| wanted(changes, key))
            .try_for_each(|((session, filter), stream)| write(*session, filter.as_slice(), stream))
    }

    fn outbound(&self, mut write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        let changes = self.changes().map(|changes| &changes.deliveries);
        let claims = &self.state.claims;
        (self.deliveries(changes).into_iter())
            .filter(|(.., delivery)| delivery.packet_id.is_some())
            .try_for_each(|(id, message, delivery)| {
                let session = self.state.sessions.at(delivery.target);
                let session = session.ok_or(OpenError::Corrupt)?;
                let claim = message.claim(id, delivery, claims, session);
                claim.map_or(Ok(()), |claim| write(id, &claim))
            })
    }

    fn inbound(
        &self,
        mut write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.inbound);
        (self.state.inbound.iter())
            .filter(|(key, _)| wanted(changes, key))
            .try_for_each(|((session, packet), record)| write(*session, *packet, record))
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
        let deliveries = changes.deliveries.noted().iter();
        deliveries
            .map(|id| StaleRow::Delivery(*id))
            .try_for_each(&mut each)?;
        let streams = changes.streams.noted().iter();
        (streams.map(|(session, filter)| StaleRow::ReplayStream(*session, filter.as_slice())))
            .try_for_each(&mut each)?;
        let inbound = changes.inbound.noted().iter();
        (inbound.map(|(session, packet)| StaleRow::Inbound(*session, *packet)))
            .try_for_each(&mut each)?;
        let held: BTreeSet<_> = self
            .held_contents(changes)
            .map(|(number, _)| number)
            .collect();
        (changes.payloads.noted().difference(&held))
            .try_for_each(|number| each(StaleRow::Payload(*number)))
    }

    fn counted(&self, mut count: impl FnMut(u64, u64) -> Written) -> Written {
        self.changes().map_or(Ok(()), |changes| {
            let mut held = self.held_contents(changes);
            held.try_for_each(|(number, references)| count(number, references))
        })
    }
}

impl<S: Deref<Target = StateView>> Rows<S> {
    /// The contents of the file that are noted and still there: the number of
    /// each, and how many hold it.
    fn held_contents<'a>(
        &'a self,
        changes: &'a StateChanges,
    ) -> impl Iterator<Item = (u64, u64)> + 'a {
        let held = contents(&self.state.messages, &self.state.shared);
        held.map(|(_, held)| (held.number, held.holders))
            .filter(|(number, _)| changes.payloads.noted().contains(number))
    }

    /// The deliveries that `changes` want, in order.
    fn deliveries(
        &self,
        changes: Option<&Taken<DeliveryId>>,
    ) -> Vec<(DeliveryId, &Message, &Delivery)> {
        let mut rows: Vec<_> = deliveries(&self.state.messages)
            .filter(|(id, ..)| wanted(changes, id))
            .collect();
        rows.sort_unstable_by_key(|(id, ..)| *id);
        rows
    }
}

#[cfg(test)]
mod tests;
