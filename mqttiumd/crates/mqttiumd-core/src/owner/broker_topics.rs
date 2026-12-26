//! The messages of the topics that the broker publishes about itself
//! (`$SYS`): each is given at QoS 0 to the connected clients that read its
//! topic, from memory, and never stored.
//!
//! The owner of the topics has their values. This module says who reads them:
//! the receivers of a new value, and the clients that a new subscription owes
//! the present one, as it owes a retained message.
use alloc::vec::Vec;

use super::{DelegatedQos0Batch, DelegatedQos0Target, Owner};
use crate::contract::ids::SessionId;
use crate::contract::live::LiveMessage;
use crate::contract::packet::{Qos, SharedBytes};
use crate::contract::pubsub::{GrantedSubscriptionChange, LiveOrigin};

/// Whether `filter` may match a topic of the broker: one that begins with a
/// wildcard does not (MQTT-4.7.2-1).
pub(super) fn reads(filter: &SharedBytes) -> bool {
    filter.as_slice().starts_with(b"$SYS/")
}

/// How many sessions an owner holds, and what they are.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Population {
    pub sessions: usize,
    /// Of these, the ones a client is connected to.
    pub connected: usize,
    pub subscriptions: usize,
}

impl Owner {
    #[must_use]
    pub fn population(&self) -> Population {
        Population {
            sessions: self.sessions.len(),
            connected: self.session_by_conn.len(),
            subscriptions: self.routes.len(),
        }
    }

    /// Keeps from now on the new subscriptions to the topics of the broker, for
    /// [`Owner::take_new_broker_readers`].
    pub fn publish_broker_topics(&mut self) {
        self.new_broker_readers.get_or_insert_default();
    }

    /// How many subscriptions there are to the topics of the broker.
    #[must_use]
    pub fn broker_subscriptions(&self) -> usize {
        self.route_index.broker_count()
    }

    /// The subscriptions made since the last call that are owed the present
    /// values, each with its filter: those that would be owed the retained
    /// messages of the filter (MQTT-3.3.1-9 to MQTT-3.3.1-11).
    pub fn take_new_broker_readers(&mut self) -> Vec<(SessionId, SharedBytes)> {
        (self.new_broker_readers.as_mut())
            .map(core::mem::take)
            .unwrap_or_default()
    }

    /// Whether `session` still has its subscription to `filter`.
    #[must_use]
    pub fn subscribes(&self, session: SessionId, filter: &SharedBytes) -> bool {
        self.route_by_key.contains_key(&(session, filter.clone()))
    }

    /// `changes` are to be applied to the subscriptions of `session`.
    pub(super) fn note_broker_readers(
        &mut self,
        session: SessionId,
        changes: &[GrantedSubscriptionChange],
    ) {
        if self.new_broker_readers.is_none() || !changes.iter().any(|change| reads(&change.topic)) {
            return;
        }
        let replayed = self.replayed(session, changes);
        let owed = (changes.iter().zip(replayed))
            .filter(|(change, replayed)| replayed.is_some() && reads(&change.topic))
            .map(|(change, _)| (session, change.topic.clone()));
        if let Some(readers) = self.new_broker_readers.as_mut() {
            readers.extend(owed);
        }
    }

    /// `payload`, the new value of `topic`, for its connected readers; `None`
    /// if there is none. The error is the number of receivers when there are
    /// more than a message may have: it goes to nobody.
    pub fn broker_message(
        &self,
        topic: &SharedBytes,
        payload: &SharedBytes,
    ) -> Result<Option<DelegatedQos0Batch>, u32> {
        let maximum = self.limits.map_or(0, |limits| limits.max_targets);
        let selected = (self.route_index)
            .select_client(
                self.routes.as_slice(),
                self.sessions.as_slice(),
                &self.session_by_id,
                None,
                topic.as_slice(),
                Qos::AtMostOnce,
                maximum,
            )
            .map_err(|_| maximum.saturating_add(1))?;
        let targets = selected
            .iter()
            .filter(|reader| self.connection_of(reader.session).is_some())
            .map(|reader| self.broker_target(reader.session, reader.rap))
            .collect();
        Ok(self.broker_batch(topic, payload, false, targets))
    }

    /// `payload`, the present value of `topic`, for `session`, which has just
    /// subscribed to it: with RETAIN 1. `None` if its client may not read the
    /// topic, or has left.
    #[must_use]
    pub fn broker_message_to(
        &self,
        session: SessionId,
        topic: &SharedBytes,
        payload: &SharedBytes,
    ) -> Option<DelegatedQos0Batch> {
        self.connection_of(session)?;
        let allowed = self.may_read(session, topic.as_slice());
        let targets = allowed.then(|| self.broker_target(session, true));
        self.broker_batch(topic, payload, true, targets.into_iter().collect())
    }

    fn broker_target(&self, session: SessionId, retain: bool) -> DelegatedQos0Target {
        DelegatedQos0Target {
            target: session,
            connection: self.live_connection(session),
            retain,
        }
    }

    fn broker_batch(
        &self,
        topic: &SharedBytes,
        payload: &SharedBytes,
        present: bool,
        targets: Vec<DelegatedQos0Target>,
    ) -> Option<DelegatedQos0Batch> {
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin: LiveOrigin::Broker { present },
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: None,
            properties: None,
        };
        (!targets.is_empty()).then_some(DelegatedQos0Batch { message, targets })
    }
}
