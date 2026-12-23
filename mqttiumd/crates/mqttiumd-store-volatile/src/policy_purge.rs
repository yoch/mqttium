//! The store side of a policy reconcile in the in-memory store: the purge of
//! queued, never-claimed deliveries a target may no longer read, and the
//! per-target count of durable QoS 1/2 obligations read at recovery. Same
//! rules as the SQLite store (`mqttiumd-store-sqlite/src/policy_purge.rs`):
//! key order, `limit` deliveries visited per page, a claimed copy kept, no
//! time guard, no receipt, a page run again removes nothing more.
//!
//! The selection and the removal are separate so that the log store can
//! record the removed identities and replay exactly them: the policy itself
//! is not part of the log.
use super::*;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_store_api::{POLICY_PURGE_PAGE_ROWS, PolicyPurgePage, PurgeScope, QueuedCount};

/// What one page selected: the deliveries to end, and where the next page
/// starts.
pub(crate) struct PurgeSelection {
    pub(crate) removed: Vec<ExpiredDelivery>,
    pub(crate) more: bool,
    pub(crate) next: Option<DeliveryId>,
}

impl VolatileStore {
    /// Reads one page; changes the representation only (inline rows are
    /// spilled, as the message expiry sweep does).
    pub(crate) fn purge_selection(
        &mut self,
        policy: &dyn AccessCheck,
        scope: &PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<PurgeSelection, ReadError> {
        if limit == 0 || limit > POLICY_PURGE_PAGE_ROWS {
            return Err(ReadError::LimitExceeded);
        }
        self.spill_inline_live();
        let mut keys: Vec<DeliveryId> = Vec::new();
        keys.try_reserve_exact(limit.min(self.obligations.len()))
            .map_err(|_| ReadError::AllocationFailed)?;
        let mut following = self.deliveries_after(after);
        keys.extend(following.by_ref().take(limit));
        let more = following.next().is_some();
        drop(following);
        let mut removed = Vec::new();
        removed
            .try_reserve_exact(keys.len())
            .map_err(|_| ReadError::AllocationFailed)?;
        for &delivery in &keys {
            let record = self
                .obligations
                .get(&delivery)
                .ok_or(ReadError::InvalidData)?;
            let target = self
                .sessions
                .get(&record.target)
                .filter(|row| row.state == SessionState::Active)
                .ok_or(ReadError::InvalidData)?;
            let publication = self
                .publications
                .get(&delivery.publication)
                .ok_or(ReadError::InvalidData)?;
            let payload = self
                .payloads
                .get(&publication.payload)
                .ok_or(ReadError::InvalidData)?;
            if self.outbound.contains_key(&delivery) {
                // Claimed for sending: it finishes (the stated rule).
                continue;
            }
            let owner = target.owner.as_ref().map(SharedBytes::as_slice);
            let in_scope = match scope {
                PurgeScope::All => true,
                PurgeScope::Principals(principals) => principals
                    .iter()
                    .any(|principal| principal.as_ref().map(SharedBytes::as_slice) == owner),
            };
            if !in_scope
                || policy.can_read(
                    owner,
                    target.client_id.as_slice(),
                    publication.topic.as_slice(),
                )
            {
                continue;
            }
            removed.push(ExpiredDelivery {
                delivery,
                target: record.target,
                payload_len: payload.bytes.len() as u64,
                qos: record.qos,
            });
        }
        Ok(PurgeSelection {
            removed,
            more,
            next: if more { keys.last().copied() } else { None },
        })
    }

    /// Ends exactly these unclaimed deliveries, all or none: a delivery that
    /// is gone or claimed refuses the whole set before anything changes.
    pub(crate) fn end_unclaimed(&mut self, removed: &[ExpiredDelivery]) -> Result<(), ReadError> {
        if removed.is_empty() {
            return Ok(());
        }
        self.spill_inline_live();
        for item in removed {
            if self.outbound.contains_key(&item.delivery)
                || self
                    .obligations
                    .get(&item.delivery)
                    .is_none_or(|record| record.target != item.target)
            {
                return Err(ReadError::InvalidData);
            }
            self.preflight_end_obligation(item.delivery)
                .map_err(|_| ReadError::InvalidData)?;
        }
        let next_rev = self.next_revision().map_err(|_| ReadError::Unavailable)?;
        for item in removed {
            self.end_obligation_in_place(item.delivery);
        }
        self.revision = next_rev;
        Ok(())
    }

    pub(crate) fn purge_page(
        &mut self,
        policy: &dyn AccessCheck,
        scope: &PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<PolicyPurgePage, ReadError> {
        let selection = self.purge_selection(policy, scope, after, limit)?;
        self.end_unclaimed(&selection.removed)?;
        page(selection)
    }

    /// Per target, the durable QoS 1/2 obligations, their payload bytes and
    /// the last obligation at QoS 0.
    pub(crate) fn queued_by_target(&self) -> Result<Vec<QueuedCount>, ReadError> {
        let mut counts: BTreeMap<SessionId, QueuedCount> = BTreeMap::new();
        let mut visit = |target: SessionId, length: Option<u64>, qos0: Option<DeliveryId>| {
            let entry = counts.entry(target).or_insert(QueuedCount {
                target,
                messages: 0,
                payload_bytes: 0,
                last_qos0: None,
            });
            entry.messages += u64::from(length.is_some());
            entry.payload_bytes += length.unwrap_or(0);
            entry.last_qos0 = entry.last_qos0.max(qos0);
        };
        for (delivery, record) in self.obligations.iter() {
            if record.qos == Qos::AtMostOnce {
                visit(record.target, None, Some(delivery));
                continue;
            }
            let publication = self
                .publications
                .get(&delivery.publication)
                .ok_or(ReadError::InvalidData)?;
            let payload = self
                .payloads
                .get(&publication.payload)
                .ok_or(ReadError::InvalidData)?;
            visit(record.target, Some(payload.bytes.len() as u64), None);
        }
        // An inline row is one claimed QoS 1 delivery to one target.
        for (_, row) in self.inline_live.iter() {
            visit(row.target, Some(row.payload.len() as u64), None);
        }
        Ok(counts.into_values().collect())
    }
}

pub(crate) fn page(selection: PurgeSelection) -> Result<PolicyPurgePage, ReadError> {
    let mut removed = BoundedVec::with_capacity(selection.removed.len())
        .map_err(|_| ReadError::AllocationFailed)?;
    for item in selection.removed {
        removed
            .try_push(item)
            .map_err(|_| ReadError::LimitExceeded)?;
    }
    Ok(PolicyPurgePage {
        removed,
        more: selection.more,
        next: selection.next,
    })
}
