//! The state an image of the log is written from: what the store held at one
//! revision, which it shares and does not copy.
//!
//! The store shares it between two commands and goes on; another thread
//! reads it. A part of a table is copied when the store first changes it
//! meanwhile (`flat_map::shared`, `ordered_map`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;

use mqttiumd_contract::flat_map::shared::{ScopedSharedMap, View};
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
use crate::message::{VPayload, VPublication};
use crate::obligations::Obligations;
use crate::read::{self, StateTables, inline_delivery};
use crate::tables::{OperationsView, RouteTargets, SessionsView};
use crate::{InlineLive, VOperation, VolatileStore};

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
    publications: View<ScopedSharedMap<PublicationId, VPublication>>,
    pub(crate) payloads: View<ScopedSharedMap<PayloadId, VPayload>>,
    obligations: View<Obligations>,
    inbound: OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
    pub(crate) inline_live: View<ScopedSharedMap<PublicationId, InlineLive>>,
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
            publications: self.publications.unwritten().share(),
            payloads: self.payloads.unwritten().share(),
            obligations: self.obligations.unwritten().share(),
            inbound: (*self.inbound).clone(),
            inline_live: self.inline_live.share(),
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

/// A row of a general table, or the inline row that stands for it.
enum Row<'a, T> {
    Stored(&'a T),
    Inline(&'a InlineLive),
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
            publications: &self.publications,
            payloads: &self.payloads,
            obligations: &self.obligations,
            inline_live: &self.inline_live,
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
            + self.retained.len()
            + self.publications.len()
            + self.payloads.len()
            + self.obligations.len()
            + self.inbound.len()
            + 3 * self.inline_live.len();
        self.lacking().filter(|_| changes.noted() < rows)
    }

    /// The rows of a general table and the inline rows that stand for some,
    /// in order: those that are `wanted`. They are found here and read from
    /// there, one table at a time.
    fn merged<'a, K: Ord + Copy, T>(
        &'a self,
        stored: impl Iterator<Item = (K, &'a T)>,
        key: impl Fn(PublicationId, &InlineLive) -> K,
        wanted: impl Fn(&K) -> bool,
    ) -> Vec<(K, Row<'a, T>)> {
        let inline = self.inline_live.iter();
        let inline = inline.map(|(id, row)| (key(id, row), Row::Inline(row)));
        let stored = stored.map(|(id, row)| (id, Row::Stored(row)));
        let rows = stored.chain(inline);
        let mut rows: Vec<_> = rows.filter(|(key, _)| wanted(key)).collect();
        rows.sort_unstable_by_key(|(key, _)| *key);
        rows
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
        let rows = state.merged(
            state.publications.iter(),
            |id, _| id,
            |id| wanted(changes, id),
        );
        rows.into_iter().try_for_each(|(id, row)| match row {
            Row::Stored(row) => {
                let record = row.record(id);
                let content = state.payloads.get(&record.payload).map(|row| row.number);
                write(id, &record, content)
            }
            Row::Inline(row) => write(
                id,
                &row.publication(id).record(id),
                Some(row.order_rev.get()),
            ),
        })
    }

    fn retained(&self, mut write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        // The tree has them by level, which is nearly the order of the bytes.
        let changes = self.changes().map(|changes| &changes.retained);
        let mut rows: Vec<_> = (self.state.retained.iter())
            .filter(|(_, row)| {
                // The text of its message, which it shares.
                let message = self.state.publications.get(&row.publication);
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
        let stored = (self.state.payloads.iter()).map(|(id, row)| {
            let (bytes, references) = (&row.bytes, row.references);
            (row.number, (id, bytes, references))
        });
        let inline = self.state.inline_live.iter();
        let inline =
            inline.map(|(_, row)| (row.order_rev.get(), (row.payload_id, &row.payload, 1)));
        // One that the file holds never changes but in the count of those
        // that hold it (`counted`).
        let mut rows: Vec<_> = (stored.chain(inline))
            .filter(|(number, _)| changes.is_none_or(|changes| changes.is_past(number)))
            .collect();
        rows.sort_unstable_by_key(|(number, _)| *number);
        rows.into_iter()
            .try_for_each(|(number, (id, bytes, references))| {
                // The file has what the store holds no longer.
                let bytes = bytes.held().ok_or(OpenError::Corrupt)?.clone();
                write(number, id, &PayloadRecord { bytes, references })
            })
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord) -> Written,
    ) -> Written {
        let changes = self.changes().map(|changes| &changes.deliveries);
        let state = &*self.state;
        let rows = state.merged(
            state.obligations.iter(),
            |id, _| inline_delivery(id),
            |id| wanted(changes, id),
        );
        rows.into_iter().try_for_each(|(id, row)| match row {
            Row::Stored(row) => write(id, row),
            Row::Inline(row) => write(id, &row.obligation()),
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
        let state = &*self.state;
        let rows = state.merged(
            state.obligations.claimed(),
            |id, _| inline_delivery(id),
            |id| wanted(changes, id),
        );
        let apart = state.obligations.claims_apart();
        let mut apart = apart.filter(|(id, _)| wanted(changes, id)).peekable();
        for (id, row) in rows {
            while let Some((before, claim)) = apart.next_if(|(before, _)| *before < id) {
                write(before, claim)?;
            }
            let claim = match row {
                Row::Stored(row) => state.obligations.claim_in(row),
                Row::Inline(row) => Some(row.outbound()),
            };
            write(id, &claim.expect("a delivery that holds a claim"))?;
        }
        apart.try_for_each(|(id, claim)| write(id, claim))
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
        let state = &*self.state;
        let stored = state
            .payloads
            .iter()
            .map(|(_, row)| (row.number, row.references));
        let inline = state
            .inline_live
            .iter()
            .map(|(_, row)| (row.order_rev.get(), 1));
        let noted = changes.payloads.noted();
        (stored.chain(inline)).filter(move |(number, _)| noted.contains(number))
    }
}

#[cfg(test)]
mod tests;
