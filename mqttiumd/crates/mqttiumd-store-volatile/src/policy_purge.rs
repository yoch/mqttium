//! The store side of a policy reconcile in the in-memory store: the purge of
//! queued, never-claimed deliveries a target may no longer read, and the
//! per-target count of durable QoS 1/2 obligations read at recovery. Its rules:
//! key order, `limit` deliveries visited per page, a claimed copy kept, no
//! time guard, no receipt, a page run again removes nothing more.
//!
//! The selection and the removal are separate so that the log store can
//! record the removed identities and replay exactly them: the policy itself
//! is not part of the log.
use super::*;
use crate::messages::deliveries;
use mqttiumd_contract::access::AccessCheck;
use mqttiumd_contract::capacity::BoundedVec;
use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_store_api::{POLICY_PURGE_PAGE_ROWS, PolicyPurgePage, PurgeScope, QueuedCount};

/// What one page selected: the deliveries to end, and where the next page
/// starts.
pub(crate) struct PurgeSelection {
    pub(crate) removed: Vec<ExpiredDelivery>,
    pub(crate) more: bool,
    pub(crate) next: Option<DeliveryId>,
}

impl VolatileStore {
    /// Reads one page.
    pub(crate) fn purge_selection(
        &self,
        policy: &dyn AccessCheck,
        scope: &PurgeScope,
        after: Option<DeliveryId>,
        limit: usize,
    ) -> Result<PurgeSelection, ReadError> {
        if limit == 0 || limit > POLICY_PURGE_PAGE_ROWS {
            return Err(ReadError::LimitExceeded);
        }
        let mut following = self.deliveries_after(after);
        let mut last = None;
        let mut removed = Vec::new();
        for (id, message, delivery) in following.by_ref().take(limit) {
            last = Some(id);
            let (session, target) = (self.sessions.at(delivery.target))
                .filter(|(_, row)| row.state == SessionState::Active)
                .ok_or(ReadError::InvalidData)?;
            let held = message.held(id.publication, &self.shared);
            let held = held.ok_or(ReadError::InvalidData)?;
            if delivery.packet_id.is_some() {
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
            if !in_scope {
                continue;
            }
            let rest = self.rest_of(id.publication, message)?;
            if policy.can_read(owner, target.client_id.as_slice(), rest.topic.as_slice()) {
                continue;
            }
            removed.push(ExpiredDelivery {
                delivery: id,
                target: *session,
                payload_len: u64::from(held.length),
                qos: delivery.stage.qos(),
            });
        }
        let more = following.next().is_some();
        Ok(PurgeSelection {
            removed,
            more,
            next: last.filter(|_| more),
        })
    }

    /// Ends exactly these unclaimed deliveries, all or none: a delivery that
    /// is gone or claimed refuses the whole set before anything changes.
    pub(crate) fn end_unclaimed(&mut self, removed: &[ExpiredDelivery]) -> Result<(), ReadError> {
        if removed.is_empty() {
            return Ok(());
        }
        for item in removed {
            let target = self.sessions.place(&item.target);
            if !(self.delivery(&item.delivery)).is_some_and(|(_, delivery)| {
                delivery.packet_id.is_none() && Some(delivery.target) == target
            }) {
                return Err(ReadError::InvalidData);
            }
            self.preflight_end_obligation(item.delivery)
                .map_err(|_| ReadError::InvalidData)?;
        }
        let next_rev = self.next_revision().map_err(|_| ReadError::Unavailable)?;
        for item in removed {
            self.end_delivery(item.delivery);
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

    /// Per target, the durable QoS 1/2 obligations and whether some are at
    /// QoS 0.
    pub(crate) fn queued_by_target(&self) -> Vec<QueuedCount> {
        let mut counts: BTreeMap<SessionId, QueuedCount> = BTreeMap::new();
        let mut visit = |target: SessionId, qos0: bool| {
            let entry = counts.entry(target).or_insert(QueuedCount {
                target,
                messages: 0,
                qos0: false,
            });
            entry.messages += u64::from(!qos0);
            entry.qos0 |= qos0;
        };
        for (.., delivery) in deliveries(&self.messages, Walk::All) {
            if let Some((target, _)) = self.sessions.at(delivery.target) {
                visit(*target, delivery.stage == Stage::AtMostOnce);
            }
        }
        counts.into_values().collect()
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
