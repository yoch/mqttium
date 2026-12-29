//! The Wills of a store, by the operation that installed them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use mqttiumd_contract::ids::OperationId;
use mqttiumd_contract::ordered_map::OrderedMap;
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_contract::will::{AT_ONCE, WillIntent, WillState};

#[derive(Debug, Default)]
pub(crate) struct Wills {
    rows: OrderedMap<OperationId, WillIntent>,
    /// The Will of each client that has one.
    by_client: BTreeMap<SharedBytes, OperationId>,
    /// Those whose time has come, as the last read knew it: a read does not walk
    /// those of the clients that are connected.
    due: BTreeSet<OperationId>,
    /// Those of the clients that have left whose time had not come, by it.
    waiting: BTreeSet<(u64, OperationId)>,
}

impl Wills {
    pub(crate) fn rows(&self) -> &OrderedMap<OperationId, WillIntent> {
        &self.rows
    }

    pub(crate) fn get(&self, id: OperationId) -> Option<&WillIntent> {
        self.rows.get(&id)
    }

    pub(crate) fn of_client(&self, client: &[u8]) -> Option<&WillIntent> {
        self.rows.get(self.by_client.get(client)?)
    }

    /// The Wills to publish at `now` after `after`, in their order.
    pub(crate) fn due_after(
        &mut self,
        after: Option<OperationId>,
        now: u64,
    ) -> impl Iterator<Item = &WillIntent> + '_ {
        while let Some((at, id)) = self.waiting.pop_first() {
            if at > now {
                self.waiting.insert((at, id));
                break;
            }
            self.due.insert(id);
        }
        let after = after.map_or(Bound::Unbounded, Bound::Excluded);
        let due = self.due.range((after, Bound::Unbounded));
        due.filter_map(|id| self.rows.get(id))
    }

    /// When the time of the next one comes, after that of the last read.
    pub(crate) fn next_due(&self) -> Option<u64> {
        self.waiting.first().map(|(at, _)| *at)
    }

    /// Those of the clients that have left.
    pub(crate) fn left(&self) -> impl Iterator<Item = &WillIntent> + '_ {
        let waiting = self.waiting.iter().map(|(_, id)| id);
        let left = self.due.iter().chain(waiting);
        left.filter_map(|id| self.rows.get(id))
    }

    /// A client that has none installs its Will.
    pub(crate) fn insert(&mut self, intent: WillIntent) {
        self.by_client.insert(intent.client_id.clone(), intent.id);
        if let WillState::Due(at) = intent.state {
            self.index(intent.id, at, AT_ONCE);
        }
        self.rows.insert(intent.id, intent);
    }

    fn index(&mut self, id: OperationId, at: u64, now: u64) {
        if at <= now {
            self.due.insert(id);
        } else {
            self.waiting.insert((at, id));
        }
    }

    fn unindex(&mut self, id: OperationId, state: WillState) {
        if let WillState::Due(at) = state
            && !self.due.remove(&id)
        {
            self.waiting.remove(&(at, id));
        }
    }

    /// The Will `id`, if there is one, is to be published from `at` on. It is
    /// `now`.
    pub(crate) fn set_due(&mut self, id: OperationId, at: u64, now: u64) {
        let Some(intent) = self.rows.get_mut(&id) else {
            return;
        };
        let before = std::mem::replace(&mut intent.state, WillState::Due(at));
        self.unindex(id, before);
        self.index(id, at, now);
    }

    /// The Wills of the clients that are connected.
    pub(crate) fn armed(&self) -> Vec<OperationId> {
        let armed = (self.rows.values()).filter(|intent| intent.state == WillState::Armed);
        armed.map(|intent| intent.id).collect()
    }

    pub(crate) fn remove(&mut self, id: OperationId) -> Option<WillIntent> {
        let removed = self.rows.remove(&id)?;
        self.unindex(id, removed.state);
        self.by_client.remove(removed.client_id.as_slice());
        Some(removed)
    }
}

#[cfg(test)]
mod tests {
    use mqttiumd_contract::ids::{
        LogicalOwnerId, OperationSeq, RunEpoch, SessionId, StoreIncarnation,
    };
    use mqttiumd_contract::packet::Qos;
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
                properties: Default::default(),
            },
            state,
        }
    }

    /// The Wills to publish, the time of the next one and the clients that have
    /// one are those a walk of all the rows finds, whatever happens to them and
    /// wherever they come from.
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
            let now = number;
            let client = next(40);
            let name = |client| format!("client-{client}");
            if wills.of_client(name(client).as_bytes()).is_none() {
                wills.insert(intent(client, number, WillState::Armed));
            }
            let ids: Vec<_> = wills.rows().keys().copied().collect();
            let id = ids[next(ids.len() as u64) as usize];
            let mut end = |wills: &mut Wills, id| match next(3) {
                0 => wills.set_due(id, AT_ONCE, now),
                1 => wills.set_due(id, now, now),
                _ => wills.set_due(id, now + next(200), now),
            };
            match number % 40 {
                0 => (wills.armed().into_iter()).for_each(|will| end(&mut wills, will)),
                1..=12 => end(&mut wills, id),
                13..=24 => {
                    assert_eq!(wills.remove(id).map(|removed| removed.id), Some(id));
                    assert_eq!(wills.remove(id), None);
                    end(&mut wills, id);
                }
                25 => {
                    let rows = std::mem::take(&mut wills).rows;
                    rows.values().for_each(|will| wills.insert(will.clone()));
                }
                _ => {}
            }
            let rows: Vec<_> = wills.rows().values().cloned().collect();
            for after in [None, Some(id)] {
                let walked =
                    (rows.iter()).filter(|will| will.state.is_due(now) && Some(will.id) > after);
                assert!(wills.due_after(after, now).eq(walked), "after {after:?}");
            }
            let later = rows.iter().filter_map(|will| match will.state {
                WillState::Due(at) if at > now => Some(at),
                _ => None,
            });
            assert_eq!(wills.next_due(), later.min());
            let left = rows.iter().filter(|will| will.state != WillState::Armed);
            assert_eq!(wills.left().count(), left.count());
            for client in 0..40 {
                let client = name(client);
                let is_its = |will: &&WillIntent| will.client_id.as_slice() == client.as_bytes();
                assert_eq!(wills.of_client(client.as_bytes()), rows.iter().find(is_its));
            }
        }
    }
}
