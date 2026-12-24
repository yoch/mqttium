//! The live deliveries, each in one row with the claim that sent it.

use std::collections::BTreeMap;
use std::sync::Arc;

use mqttiumd_contract::flat_map::shared::{ScopedSharedMap, View};
use mqttiumd_contract::ids::{DeliveryId, OperationId, OperationSeq, OutboundPacketId};
use mqttiumd_contract::scoped_map::ScopedKey;
use mqttiumd_store_api::{ObligationRecord, OutboundRecord};

type Scope = <OperationId as ScopedKey>::Scope;

/// The most scopes a row names by their place.
const SCOPES: usize = 1_024;

/// A live delivery. Its claim is for the same session at the same revision.
#[derive(Clone, Debug)]
pub(crate) struct Obligation {
    pub record: ObligationRecord,
    claim: Option<Claim>,
}

#[derive(Clone, Copy, Debug)]
struct Claim {
    operation: OperationSeq,
    packet_id: OutboundPacketId,
    /// The place of the scope of `operation` in `Obligations::scopes`.
    scope: u16,
}

#[derive(Debug, Default)]
pub(crate) struct Obligations {
    rows: ScopedSharedMap<DeliveryId, Obligation>,
    /// The scopes of the operations that claimed, in the order they came: one
    /// for each owner of each run.
    scopes: Arc<Vec<Scope>>,
    claimed: usize,
    /// The claims that no row holds: of no delivery, for another session or
    /// at another revision than theirs, which no opening accepts, or of a
    /// scope that has no place.
    apart: BTreeMap<DeliveryId, OutboundRecord>,
}

impl Obligations {
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    /// The number of the claims.
    pub(crate) fn claims(&self) -> usize {
        self.claimed + self.apart.len()
    }

    #[inline]
    pub(crate) fn contains_key(&self, id: &DeliveryId) -> bool {
        self.rows.contains_key(id)
    }

    #[inline]
    pub(crate) fn get(&self, id: &DeliveryId) -> Option<&ObligationRecord> {
        self.rows.get(id).map(|row| &row.record)
    }

    #[inline]
    pub(crate) fn get_mut(&mut self, id: &DeliveryId) -> Option<&mut ObligationRecord> {
        self.rows.get_mut(id).map(|row| &mut row.record)
    }

    /// The delivery `id` and its claim, if it has one.
    #[inline]
    pub(crate) fn with_claim(
        &self,
        id: &DeliveryId,
    ) -> Option<(&ObligationRecord, Option<OutboundRecord>)> {
        let row = self.rows.get(id)?;
        let claim = self.claim_in(row).or_else(|| self.claim_apart(id));
        Some((&row.record, claim))
    }

    /// The claim of `id`, a delivery or not.
    #[inline]
    pub(crate) fn claim(&self, id: &DeliveryId) -> Option<OutboundRecord> {
        let row = self.rows.get(id);
        row.and_then(|row| self.claim_in(row))
            .or_else(|| self.claim_apart(id))
    }

    #[inline]
    pub(crate) fn is_claimed(&self, id: &DeliveryId) -> bool {
        self.claim(id).is_some()
    }

    /// The claim that `row` holds.
    #[inline]
    pub(crate) fn claim_in(&self, row: &Obligation) -> Option<OutboundRecord> {
        let claim = row.claim?;
        let scope = self.scopes[usize::from(claim.scope)];
        Some(OutboundRecord {
            target: row.record.target,
            target_revision: row.record.target_revision,
            packet_id: claim.packet_id,
            claim: OperationId::from_parts(scope, claim.operation),
        })
    }

    #[inline]
    fn claim_apart(&self, id: &DeliveryId) -> Option<OutboundRecord> {
        if self.apart.is_empty() {
            return None;
        }
        self.apart.get(id).copied()
    }

    /// `id` is live, and not claimed.
    #[inline]
    pub(crate) fn insert(&mut self, id: DeliveryId, record: ObligationRecord) {
        let row = Obligation {
            record,
            claim: None,
        };
        let old = self.rows.insert(id, row);
        self.claimed -= usize::from(old.is_some_and(|old| old.claim.is_some()));
    }

    /// `claim` sends `id`.
    #[inline]
    pub(crate) fn set_claim(&mut self, id: DeliveryId, claim: OutboundRecord) {
        let place = self.place(claim.claim.scope());
        let row = self.rows.get_mut(&id).filter(|row| {
            row.record.target == claim.target && row.record.target_revision == claim.target_revision
        });
        let (Some(row), Some(scope)) = (row, place) else {
            self.apart.insert(id, claim);
            return;
        };
        let old = row.claim.replace(Claim {
            operation: claim.claim.sequence(),
            packet_id: claim.packet_id,
            scope,
        });
        self.claimed += usize::from(old.is_none());
    }

    /// The place of `scope`, which takes one if there is room.
    #[inline]
    fn place(&mut self, scope: Scope) -> Option<u16> {
        // The run that claims is the last that came.
        let known = self.scopes.iter().rposition(|held| *held == scope);
        let place = known.unwrap_or(self.scopes.len());
        if known.is_none() {
            if place == SCOPES {
                return None;
            }
            Arc::make_mut(&mut self.scopes).push(scope);
        }
        u16::try_from(place).ok()
    }

    /// `id` is no longer live. Its claim goes with it.
    #[inline]
    pub(crate) fn remove(
        &mut self,
        id: &DeliveryId,
    ) -> Option<(ObligationRecord, Option<OutboundRecord>)> {
        let row = self.rows.remove(id)?;
        let claim = self.claim_in(&row);
        self.claimed -= usize::from(claim.is_some());
        let claim = claim.or_else(|| {
            if self.apart.is_empty() {
                return None;
            }
            self.apart.remove(id)
        });
        Some((row.record, claim))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (DeliveryId, &ObligationRecord)> + '_ {
        self.rows.iter().map(|(id, row)| (id, &row.record))
    }

    /// The deliveries that hold a claim ([`Self::claim_in`]).
    pub(crate) fn claimed(&self) -> impl Iterator<Item = (DeliveryId, &Obligation)> + '_ {
        self.rows.iter().filter(|(_, row)| row.claim.is_some())
    }

    /// The claims that no delivery holds, in order.
    pub(crate) fn claims_apart(&self) -> impl Iterator<Item = (DeliveryId, &OutboundRecord)> + '_ {
        self.apart.iter().map(|(id, claim)| (*id, claim))
    }

    /// The deliveries that are claimed, and what the claim is of if it is of
    /// none.
    pub(crate) fn claimed_ids(&self) -> impl Iterator<Item = DeliveryId> + '_ {
        let held = self.claimed().map(|(id, _)| id);
        held.chain(self.apart.keys().copied())
    }

    /// The same rows, for a reader.
    pub(crate) fn share(&mut self) -> View<Self> {
        let (scopes, claimed) = (Arc::clone(&self.scopes), self.claimed);
        let apart = self.apart.clone();
        self.rows.share().map(|rows| Self {
            rows,
            scopes,
            claimed,
            apart,
        })
    }
}

#[cfg(test)]
mod tests;
