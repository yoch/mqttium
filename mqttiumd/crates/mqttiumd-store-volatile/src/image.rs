//! The state an image of the log is written from: what the store held at one
//! revision, which it shares and does not copy.
//!
//! The store shares it between two commands and goes on; another thread
//! reads it. A part of a table is copied when the store first changes it
//! meanwhile (`flat_map::shared`, `ordered`).

use std::collections::BTreeMap;

use mqttiumd_contract::flat_map::shared::{ScopedSharedMap, View};
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PayloadId, PublicationId, SessionId,
};
use mqttiumd_contract::receipts::{ReceiptClosure, ReceiptOrigin};
use mqttiumd_contract::will::WillIntent;
use mqttiumd_store_api::{
    InboundRecord, ObligationRecord, OpenReceipts, OperationRecord, OutboundRecord, PayloadRecord,
    PublicationRecord, ReadBudget, ReadError, ReplayStreamRecord, RetainedRecord, RouteTarget,
    SessionRecord,
};
use mqttiumd_store_sqlite::{StateMeta, StateRows, Written};

use crate::ordered::OrderedMap;
use crate::read::{self, StateTables, inline_delivery};
use crate::tables::{OperationsView, RouteTargets, SessionsView};
use crate::{InlineLive, VOperation, VPayload, VPublication, VolatileStore};

/// The tables of a store at one revision, to read.
pub(crate) struct StateView {
    meta: StateMeta,
    sessions: SessionsView,
    wills: OrderedMap<OperationId, WillIntent>,
    routes: OrderedMap<Vec<u8>, RouteTargets>,
    operations: OperationsView<VOperation>,
    fences: OrderedMap<OperationId, ()>,
    receipt_frontiers: BTreeMap<ReceiptOrigin, ReceiptClosure>,
    retained: OrderedMap<Vec<u8>, RetainedRecord>,
    publications: View<ScopedSharedMap<PublicationId, VPublication>>,
    payloads: View<ScopedSharedMap<PayloadId, VPayload>>,
    obligations: View<ScopedSharedMap<DeliveryId, ObligationRecord>>,
    outbound: View<ScopedSharedMap<DeliveryId, OutboundRecord>>,
    inbound: OrderedMap<(SessionId, InboundPacketId), InboundRecord>,
    inline_live: View<ScopedSharedMap<PublicationId, InlineLive>>,
}

impl VolatileStore {
    /// The state as it is now. No message, session or receipt is copied (the
    /// receipt frontiers are, 64 at most), and nothing can fail.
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
            next_session: self.meta.next_session,
            session_clock: self.meta.session_clock.as_ref(),
            accounts: &self.meta.accounts,
            sessions: self.sessions.rows(&self.sessions.places()),
            wills: &self.wills,
            routes: &self.routes,
            receipts: self.operations.len + self.fences.len(),
            open_receipts,
            receipt_frontiers: &self.receipt_frontiers,
            retained: &self.retained,
            publications: &self.publications,
            payloads: &self.payloads,
            obligations: &self.obligations,
            outbound: &self.outbound,
            inline_live: &self.inline_live,
            inbound: self.inbound.len(),
        })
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
        (self.retained.iter()).try_for_each(|(topic, record)| write(topic, record))
    }

    /// None: the store has no place for one (`VolatileStore::import`).
    fn replay_streams(
        &self,
        _: impl FnMut(SessionId, &[u8], &ReplayStreamRecord) -> Written,
    ) -> Written {
        Ok(())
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
