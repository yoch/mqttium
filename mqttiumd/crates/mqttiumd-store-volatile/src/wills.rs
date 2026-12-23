//! The Wills of a store, by the operation that installed them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use mqttiumd_contract::ids::OperationId;
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::will::{WillIntent, WillState};

#[derive(Debug, Default)]
pub(crate) struct Wills {
    rows: OrderedMap<OperationId, WillIntent>,
    /// The Wills of each client that has one.
    by_client: BTreeMap<Vec<u8>, usize>,
    /// Those to publish: to read them does not walk those of the clients
    /// that are connected.
    pending: BTreeSet<OperationId>,
}

impl Wills {
    pub(crate) fn new(rows: BTreeMap<OperationId, WillIntent>) -> Self {
        let mut wills = Self::default();
        for (id, intent) in rows {
            wills.note(id, &intent);
            wills.rows.insert(id, intent);
        }
        wills
    }

    fn note(&mut self, id: OperationId, intent: &WillIntent) {
        let client = intent.client_id.as_slice().to_vec();
        *self.by_client.entry(client).or_insert(0) += 1;
        if intent.state == WillState::Pending {
            self.pending.insert(id);
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) fn rows(&self) -> &OrderedMap<OperationId, WillIntent> {
        &self.rows
    }

    pub(crate) fn get(&self, id: OperationId) -> Option<&WillIntent> {
        self.rows.get(&id)
    }

    pub(crate) fn has_client(&self, client: &[u8]) -> bool {
        self.by_client.contains_key(client)
    }

    /// The Wills to publish after `after`, in their order.
    pub(crate) fn pending_after(
        &self,
        after: Option<OperationId>,
    ) -> impl Iterator<Item = &WillIntent> + '_ {
        let after = after.map_or(Bound::Unbounded, Bound::Excluded);
        let pending = self.pending.range((after, Bound::Unbounded));
        pending.filter_map(|id| self.rows.get(id))
    }

    /// A client that has none installs its Will.
    pub(crate) fn insert(&mut self, intent: WillIntent) {
        self.note(intent.id, &intent);
        self.rows.insert(intent.id, intent);
    }

    /// The Will `id`, if there is one, is to be published.
    pub(crate) fn set_pending(&mut self, id: OperationId) {
        if let Some(intent) = self.rows.get_mut(&id) {
            intent.state = WillState::Pending;
            self.pending.insert(id);
        }
    }

    /// No client is connected any more.
    pub(crate) fn set_all_pending(&mut self) {
        let armed = self.rows.keys().filter(|id| !self.pending.contains(id));
        for id in armed.copied().collect::<Vec<_>>() {
            self.set_pending(id);
        }
    }

    pub(crate) fn remove(&mut self, id: OperationId) -> Option<WillIntent> {
        let removed = self.rows.remove(&id)?;
        self.pending.remove(&id);
        let client = removed.client_id.as_slice();
        if let Some(count) = self.by_client.get_mut(client) {
            *count -= 1;
            if *count == 0 {
                self.by_client.remove(client);
            }
        }
        Some(removed)
    }
}

#[cfg(test)]
mod tests {
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationSeq, RunEpoch, SessionId, StoreIncarnation,
    };
    use mqttiumd_contract::packet::Qos;
    use mqttiumd_contract::packet::SharedBytes;
    use mqttiumd_contract::will::WillSpec;

    use super::*;

    fn intent(client: u64, number: u64, state: WillState) -> WillIntent {
        let bytes = |bytes: &[u8]| SharedBytes::copy_from(bytes, 64).unwrap();
        WillIntent {
            id: OperationId::new(
                StoreIncarnation::new(1),
                RunEpoch::new(1),
                LogicalOwnerId::new(0),
                OperationSeq::new(number),
            ),
            session: SessionId::new(number),
            client_id: bytes(format!("client-{client}").as_bytes()),
            owner: None,
            spec: WillSpec {
                retain: false,
                qos: Qos::AtMostOnce,
                topic: bytes(b"w"),
                payload: bytes(b"gone"),
            },
            state,
        }
    }

    /// The Wills to publish and the clients that have one are those a walk of
    /// all the rows finds, whatever happens to them and wherever they come
    /// from.
    #[test]
    fn the_wills_to_publish_are_those_of_a_walk_of_all() {
        let mut wills = Wills::default();
        let mut state = 0x5eed_u64;
        let mut next = move |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % below
        };
        for number in 1..4_000 {
            let client = next(40);
            if !wills.has_client(format!("client-{client}").as_bytes()) {
                wills.insert(intent(client, number, WillState::Armed));
            }
            let ids: Vec<_> = wills.rows().keys().copied().collect();
            let id = ids[next(ids.len() as u64) as usize];
            match next(40) {
                0 => wills.set_all_pending(),
                1..=12 => wills.set_pending(id),
                13..=24 => {
                    assert_eq!(wills.remove(id).map(|removed| removed.id), Some(id));
                    assert_eq!(wills.remove(id), None);
                    wills.set_pending(id);
                }
                25 => wills = Wills::new(wills.rows().to_btree()),
                _ => {}
            }
            assert_eq!(wills.len(), wills.rows().len());
            for after in [None, Some(id)] {
                let walked = (wills.rows().values())
                    .filter(|will| will.state == WillState::Pending && Some(will.id) > after);
                assert!(wills.pending_after(after).eq(walked), "after {after:?}");
            }
            for client in 0..40 {
                let client = format!("client-{client}");
                let walked = (wills.rows().values())
                    .any(|will| will.client_id.as_slice() == client.as_bytes());
                assert_eq!(wills.has_client(client.as_bytes()), walked);
            }
        }
    }
}
