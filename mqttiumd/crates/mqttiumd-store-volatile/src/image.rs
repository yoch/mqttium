//! The state an image of the log is written from: what the store held at one
//! revision, which it shares and does not copy.
//!
//! The store shares it between two commands and goes on; another thread
//! reads it. A part of a table is copied when the store first changes it
//! meanwhile (`flat_map::shared`, `ordered_map`).

use std::collections::BTreeMap;

use mqttiumd_contract::flat_map::FlatMap;
use mqttiumd_contract::flat_map::shared::{ScopedSharedMap, View};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::retained_trie::RetainedTrie;
use mqttiumd_contract::will::{WillIntent, WillState};
use mqttiumd_store_api::{
    InboundRecord, InventoryRows, ObligationRecord, OperationRecord, OutboundRecord, PayloadRecord,
    PublicationRecord, ReadError, ReplayStreamRecord, RetainedRecord, RouteTarget, SessionRecord,
    SessionState,
};
use mqttiumd_store_sqlite::{StateMeta, StateRows, Written};

use crate::tables::{OperationsView, RouteTargets, SessionsView, VSession};
use crate::{InlineLive, VOperation, VPayload, VPublication, VolatileStore};

/// The tables of a store at one revision, to read.
pub(crate) struct StateView {
    meta: StateMeta,
    sessions: SessionsView,
    wills: OrderedMap<OperationId, WillIntent>,
    routes: OrderedMap<Vec<u8>, RouteTargets>,
    streams: OrderedMap<(SessionId, SharedBytes), ReplayStreamRecord>,
    operations: OperationsView<VOperation>,
    fences: OrderedMap<OperationId, ()>,
    receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    retained: RetainedTrie<RetainedRecord>,
    publications: View<ScopedSharedMap<PublicationId, VPublication>>,
    payloads: View<ScopedSharedMap<PayloadId, VPayload>>,
    obligations: View<ScopedSharedMap<DeliveryId, ObligationRecord>>,
    outbound: View<ScopedSharedMap<DeliveryId, OutboundRecord>>,
    inbound: OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
    inline_live: View<ScopedSharedMap<PublicationId, InlineLive>>,
}

impl VolatileStore {
    /// The state as it is now. No row is copied, and nothing can fail.
    pub(crate) fn share_state(&mut self) -> StateView {
        StateView {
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
            sessions: self.sessions.share(),
            wills: self.wills.rows().clone(),
            routes: self.routes.clone(),
            streams: self.streams.rows().clone(),
            operations: self.operations.share(),
            fences: self.fences.clone(),
            receipt_frontiers: self.receipt_frontiers.clone(),
            retained: self.retained.clone(),
            publications: self.publications.share(),
            payloads: self.payloads.share(),
            obligations: self.obligations.share(),
            outbound: self.outbound.share(),
            inbound: self.inbound.clone(),
            inline_live: self.inline_live.share(),
        }
    }
}

/// A row of a general table, or the inline row that stands for it.
enum Row<'a, T> {
    Stored(&'a T),
    Inline(&'a InlineLive),
}

/// The one delivery of an inline row.
fn inline_delivery(publication: PublicationId) -> DeliveryId {
    DeliveryId {
        publication,
        index: 0,
    }
}

impl StateView {
    /// Whether an opening accepts how the rows refer to one another. What a
    /// row holds was checked by the command that wrote it, or by the last
    /// opening.
    pub(crate) fn check(&self) -> Result<(), ReadError> {
        let inline = self.inline_live.len();
        let held = InventoryRows {
            routes: self.routes.values().map(RouteTargets::len).sum(),
            sessions: self.sessions.len,
            replay_streams: self.streams.len(),
            inbound: self.inbound.len(),
            obligations: self.obligations.len() + inline,
            receipts: self.operations.len + self.fences.len(),
            receipt_origins: self.receipt_frontiers.len(),
            claims: self.outbound.len() + inline,
            retained: self.retained.len(),
            wills: self.wills.len(),
        };
        if !held.within_format() {
            return Err(ReadError::LimitExceeded);
        }
        let mut sessions: FlatMap<SessionId, &VSession> = FlatMap::new();
        for (id, row) in self.sessions.iter() {
            sessions.insert(id, row);
        }
        let active = |id: &SessionId| {
            let row = sessions.get(id).copied();
            row.filter(|row| row.state == SessionState::Active)
        };
        let serves = |target, revision: Revision| {
            active(&target).is_some_and(|session| session.revision == revision)
        };

        let mut copies = self.obligations.iter();
        let mut claims = self.outbound.iter();
        let mut inline = self.inline_live.iter();
        let mut retained = self.retained.values();
        let mut wills = self.wills.iter();
        let mut streams = self.streams.iter();
        // The replay of each session that is served next.
        let mut first: FlatMap<SessionId, (Revision, &SharedBytes)> = FlatMap::new();
        for ((session, filter), stream) in self.streams.iter() {
            let place = (stream.cutoff_rev, filter);
            if first.get(session).is_none_or(|first| place < *first) {
                first.insert(*session, place);
            }
        }
        let whole = copies.all(|(id, _)| {
            self.publications.contains_key(&id.publication)
                || self.inline_live.contains_key(&id.publication)
        }) && claims.all(|(id, claim)| {
            self.obligations.get(&id).is_some_and(|copy| {
                (copy.target, copy.target_revision) == (claim.target, claim.target_revision)
            }) && serves(claim.target, claim.target_revision)
        }) && inline.all(|(_, row)| serves(row.target, row.target_revision))
            && retained.all(|record| {
                (self.publications.get(&record.publication))
                    .is_some_and(|message| self.payloads.contains_key(&message.payload))
            })
            && wills.all(|(id, intent)| {
                intent.state != WillState::Armed
                    || active(&intent.session).is_some_and(|session| {
                        self.sessions.opened_by(intent.session, session) == Some(*id)
                            && session.client_id.as_slice() == intent.client_id.as_slice()
                            && session.detached.is_none()
                    })
            })
            && streams.all(|((session, filter), stream)| {
                (self.routes.get(filter.as_slice()))
                    .is_some_and(|targets| targets.get(*session).is_some())
                    && stream.cutoff_rev.get() <= self.meta.revision
                    && (stream.after_topic.is_none()
                        || first.get(session) == Some(&(stream.cutoff_rev, filter)))
            });
        whole.then_some(()).ok_or(ReadError::InvalidData)
    }

    /// The rows of a general table and the inline rows that stand for some,
    /// in order. They are found here and read from there, one table at a
    /// time.
    fn merged<'a, K: Ord + Copy, T>(
        &'a self,
        stored: impl Iterator<Item = (K, &'a T)>,
        key: impl Fn(PublicationId, &InlineLive) -> K,
    ) -> Vec<(K, Row<'a, T>)> {
        let inline = self.inline_live.iter();
        let inline = inline.map(|(id, row)| (key(id, row), Row::Inline(row)));
        let stored = stored.map(|(id, row)| (id, Row::Stored(row)));
        let mut rows: Vec<_> = stored.chain(inline).collect();
        rows.sort_unstable_by_key(|(key, _)| *key);
        rows
    }
}

impl StateRows for StateView {
    fn meta(&self) -> StateMeta {
        self.meta
    }

    fn sessions(&self, mut write: impl FnMut(SessionId, &SessionRecord) -> Written) -> Written {
        let mut rows: Vec<_> = self.sessions.iter().collect();
        rows.sort_unstable_by_key(|(id, _)| *id);
        (rows.into_iter()).try_for_each(|(id, row)| write(id, &self.sessions.record(id, row)))
    }

    fn wills(&self, mut write: impl FnMut(OperationId, &WillIntent) -> Written) -> Written {
        (self.wills.iter()).try_for_each(|(id, intent)| write(*id, intent))
    }

    fn routes(&self, mut write: impl FnMut(&[u8], usize, &RouteTarget) -> Written) -> Written {
        (self.routes.iter()).try_for_each(|(topic, targets)| {
            (targets.iter().enumerate()).try_for_each(|(at, target)| write(topic, at, target))
        })
    }

    fn operations(
        &self,
        mut write: impl FnMut(OperationId, &OperationRecord) -> Written,
    ) -> Written {
        let rows = self.operations.iter_ordered();
        rows.into_iter().try_for_each(|(id, row)| {
            let record = OperationRecord {
                recipe: row.recipe.to_canonical_vec(),
                decision: row.decision,
            };
            write(id, &record)
        })
    }

    fn fences(&self, write: impl FnMut(OperationId) -> Written) -> Written {
        self.fences.keys().copied().try_for_each(write)
    }

    fn receipt_frontiers(&self, write: impl FnMut(&ReceiptClosure) -> Written) -> Written {
        self.receipt_frontiers.values().try_for_each(write)
    }

    fn publications(
        &self,
        mut write: impl FnMut(PublicationId, &PublicationRecord) -> Written,
    ) -> Written {
        let rows = self.merged(self.publications.iter(), |id, _| id);
        rows.into_iter().try_for_each(|(id, row)| match row {
            Row::Stored(row) => write(id, &row.record()),
            Row::Inline(row) => write(id, &row.publication().record()),
        })
    }

    fn retained(&self, mut write: impl FnMut(&[u8], &RetainedRecord) -> Written) -> Written {
        // The tree has them by level, which is nearly the order of the bytes.
        let mut rows: Vec<_> = self.retained.iter().collect();
        rows.sort_by_key(|(topic, _)| *topic);
        (rows.into_iter()).try_for_each(|(topic, record)| write(topic, record))
    }

    fn payloads(&self, mut write: impl FnMut(PayloadId, &PayloadRecord) -> Written) -> Written {
        let rows = self.merged(self.payloads.iter(), |_, row| row.payload_id);
        rows.into_iter().try_for_each(|(id, row)| {
            let (bytes, references) = match row {
                Row::Stored(row) => (row.bytes.clone(), row.references),
                Row::Inline(row) => (row.payload.clone(), 1),
            };
            write(id, &PayloadRecord { bytes, references })
        })
    }

    fn obligations(
        &self,
        mut write: impl FnMut(DeliveryId, &ObligationRecord) -> Written,
    ) -> Written {
        let rows = self.merged(self.obligations.iter(), |id, _| inline_delivery(id));
        rows.into_iter().try_for_each(|(id, row)| match row {
            Row::Stored(row) => write(id, row),
            Row::Inline(row) => write(id, &row.obligation()),
        })
    }

    fn replay_streams(
        &self,
        mut write: impl FnMut(SessionId, &[u8], &ReplayStreamRecord) -> Written,
    ) -> Written {
        (self.streams.iter())
            .try_for_each(|((session, filter), stream)| write(*session, filter.as_slice(), stream))
    }

    fn outbound(&self, mut write: impl FnMut(DeliveryId, &OutboundRecord) -> Written) -> Written {
        let rows = self.merged(self.outbound.iter(), |id, _| inline_delivery(id));
        rows.into_iter().try_for_each(|(id, row)| match row {
            Row::Stored(row) => write(id, row),
            Row::Inline(row) => write(id, &row.outbound()),
        })
    }

    fn inbound(
        &self,
        mut write: impl FnMut(SessionId, InboundPacketId, &InboundRecord) -> Written,
    ) -> Written {
        (self.inbound.iter())
            .try_for_each(|((session, packet), record)| write(*session, *packet, record))
    }
}

#[cfg(test)]
mod tests;
