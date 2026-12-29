//! The tables of the store, each with what changed of it since its rows were
//! last written to the file (`mqttiumd_store_api::changes`).

use std::collections::BTreeMap;
use std::ops::Deref;

use mqttiumd_contract::flat_map::shared::Walk;
use mqttiumd_contract::ids::{
    DeliveryId, InboundPacketId, OperationId, PublicationId, Revision, SessionId,
};
use mqttiumd_contract::packet::SharedBytes;
use mqttiumd_store_api::changes::{Changes, Taken};

use crate::messages::{contents, deliveries};
use crate::replay::StreamKey;
use crate::{OpenError, VolatileStore};

/// A table whose rows have the keys `K` in the file. It is read as it is, and
/// changed only with the key of the row that changes.
#[derive(Debug)]
pub(crate) struct Noted<T, K> {
    rows: T,
    /// None in a store that has no file, or none yet.
    changes: Option<Changes<K>>,
}

impl<T, K> Deref for Noted<T, K> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.rows
    }
}

impl<T, K> From<T> for Noted<T, K> {
    fn from(rows: T) -> Self {
        Self {
            rows,
            changes: None,
        }
    }
}

impl<T, K: Ord + Clone> Noted<T, K> {
    /// The rows are those of the file: `greatest` is their greatest key.
    fn follow(&mut self, greatest: Option<K>) {
        let mut changes = Changes::default();
        if let Some(greatest) = greatest {
            changes.touch(&greatest);
        }
        let _ = changes.take();
        self.changes = Some(changes);
    }

    /// The row `key` changes, or one kept elsewhere that stands for it.
    #[inline]
    pub(crate) fn touch(&mut self, key: &K) {
        if let Some(changes) = &mut self.changes {
            changes.touch(key);
        }
    }

    /// The table, for a change of the row `key`.
    #[inline]
    pub(crate) fn change(&mut self, key: &K) -> &mut T {
        self.touch(key);
        &mut self.rows
    }

    /// The table, for what is no change of a row as the file holds it.
    #[inline]
    pub(crate) fn unwritten(&mut self) -> &mut T {
        &mut self.rows
    }

    fn take(&mut self) -> Option<Taken<K>> {
        self.changes.as_mut().map(Changes::take)
    }
}

/// What changed of the state between two writes of its file.
#[derive(Debug)]
pub(crate) struct StateChanges {
    /// The revision of the state they follow.
    pub since: u64,
    pub sessions: Taken<SessionId>,
    pub wills: Taken<OperationId>,
    /// By filter: its targets are written together, for their places change.
    pub routes: Taken<SharedBytes>,
    pub streams: Taken<StreamKey>,
    /// By the revision that ended them.
    pub kept: Taken<Revision>,
    pub operations: Taken<OperationId>,
    pub fences: Taken<OperationId>,
    pub retained: Taken<SharedBytes>,
    pub publications: Taken<PublicationId>,
    pub obligations: Taken<DeliveryId>,
    pub claims: Taken<DeliveryId>,
    /// How many hold each content of the file for which that changed, by its
    /// number. None: the content left.
    pub counts: BTreeMap<u64, u64>,
    pub inbound: Taken<(SessionId, InboundPacketId)>,
}

impl StateChanges {
    /// How many rows of the file changed.
    pub(crate) fn noted(&self) -> usize {
        self.sessions.noted().len()
            + self.wills.noted().len()
            + self.routes.noted().len()
            + self.streams.noted().len()
            + self.kept.noted().len()
            + self.operations.noted().len()
            + self.fences.noted().len()
            + self.retained.noted().len()
            + self.publications.noted().len()
            + self.obligations.noted().len()
            + self.claims.noted().len()
            + self.counts.len()
            + self.inbound.noted().len()
    }
}

impl VolatileStore {
    /// The state is the one that the file holds: what changes from now on is
    /// what the file lacks.
    pub(crate) fn follow_file(&mut self) -> Result<(), OpenError> {
        let numbers =
            contents(&self.messages, &self.shared, Walk::All).map(|(_, held)| held.number);
        let greatest = numbers.max();
        // A content stored from now on has a greater number.
        if greatest.is_some_and(|number| number > self.revision) {
            return Err(OpenError::Corrupt);
        }
        self.written = self.revision;
        self.follows_file = true;
        let greatest = self.sessions.iter().map(|(id, _)| *id).max();
        self.sessions.follow(greatest);
        let greatest = self.wills.rows().keys().max().copied();
        self.wills.follow(greatest);
        let greatest = self.routes.keys().max().cloned();
        self.routes.follow(greatest);
        let greatest = self.streams.rows().keys().next_back().copied();
        self.streams.follow(greatest);
        let greatest = self.kept.rows().keys().next_back().copied();
        self.kept.follow(greatest);
        let greatest = self.operations.keys().into_iter().max();
        self.operations.follow(greatest);
        let greatest = self.fences.keys().max().copied();
        self.fences.follow(greatest);
        let greatest = self.messages.iter().map(|(id, _)| id).max();
        self.messages.follow(greatest);
        let greatest = deliveries(&self.messages, Walk::All)
            .map(|(id, ..)| id)
            .max();
        self.obligations_by_target.follow(greatest);
        let claimed = deliveries(&self.messages, Walk::All)
            .filter(|(.., delivery)| delivery.packet_id.is_some());
        let greatest = claimed.map(|(id, ..)| id).max();
        self.claims.follow(greatest);
        let greatest = self.inbound.keys().max().copied();
        self.inbound.follow(greatest);
        let topics = self.retained.iter().map(|(topic, _)| topic);
        let greatest = topics.max().map(|topic| {
            SharedBytes::copy_from(topic, topic.len()).expect("a topic fits its own length")
        });
        self.retained.follow(greatest);
        drop(self.share_state());
        self.settle();
        Ok(())
    }

    /// What changed since the last call. The changes that follow start from
    /// the state as it is now, which the caller writes to the file. None in a
    /// store that follows no file.
    pub(crate) fn take_changes(&mut self) -> Option<StateChanges> {
        Some(StateChanges {
            since: std::mem::replace(&mut self.written, self.revision),
            sessions: self.sessions.take()?,
            wills: self.wills.take()?,
            routes: self.routes.take()?,
            streams: self.streams.take()?,
            kept: self.kept.take()?,
            operations: self.operations.take()?,
            fences: self.fences.take()?,
            retained: self.retained.take()?,
            publications: self.messages.take()?,
            obligations: self.obligations_by_target.take()?,
            claims: self.claims.take()?,
            counts: std::mem::take(&mut self.counts),
            inbound: self.inbound.take()?,
        })
    }

    /// The content `number` is held by `holders` now.
    #[inline]
    pub(crate) fn note_count(&mut self, number: u64, holders: u64) {
        if number <= self.written {
            self.counts.insert(number, holders);
        }
    }
}
