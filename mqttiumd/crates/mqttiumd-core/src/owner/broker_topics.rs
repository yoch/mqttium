//! The messages of the topics that the broker publishes about itself
//! (`$SYS`): each is given at QoS 0 to the connected clients that read its
//! topic, from memory, and never stored.
//!
//! The owner of the topics has their values. This module says who reads them:
//! the receivers of a new value, and the clients that a new subscription owes
//! the present one, as it owes a retained message.
use alloc::vec::Vec;

use super::groups::Published;
use super::routing::{Selected, Selection};
use super::{CapacityNeed, CoreFault, Exhaustion, LiveQos0Batch, LiveQos0Target, Owner, Stop};
use crate::contract::effects::ReserveRefused;
use crate::contract::ids::SessionId;
use crate::contract::live::LiveMessage;
use crate::contract::packet::{Qos, SharedBytes};
use crate::contract::properties::CopyProperties;
use crate::contract::pubsub::{GrantedSubscriptionChange, LiveOrigin};
use crate::contract::subscription_id::{GroupCopy, ReceiverIds};
use crate::contract::topic::matched;

/// Whether `filter` may match a topic of the broker: one that begins with a
/// wildcard does not (MQTT-4.7.2-1).
pub(super) fn reads(filter: &SharedBytes) -> bool {
    matched(filter.as_slice()).starts_with(b"$SYS/")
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

    /// `payload`, the new value of `topic`, for its connected readers and one
    /// member of each group that reads it; `None` if there is none. The error is
    /// the number of receivers when there are more than a message may have: it
    /// goes to nobody.
    pub fn broker_message(
        &mut self,
        topic: &SharedBytes,
        payload: &SharedBytes,
    ) -> Result<Option<LiveQos0Batch>, u32> {
        let maximum = self.limits.map_or(0, |limits| limits.max_targets);
        let message = Published {
            source: None,
            topic: topic.as_slice(),
            qos: Qos::AtMostOnce,
            maximum,
        };
        let mut selected = Selection::empty();
        let mut draft = self.new_draft();
        self.choose_receivers(message, &mut selected, &mut draft)
            .map_err(|_| maximum.saturating_add(1))?;
        self.pass_turns(&mut draft);
        let reads = |to: &Selected| self.broker_target((to.session, to.group), to.rap);
        let targets = selected.iter().filter_map(reads).collect();
        let copies = selected.copies(None);
        Ok(self.broker_batch((topic, payload, copies), false, targets))
    }

    /// `payload`, the present value of `topic`, for `session`, which has just
    /// subscribed to it by `filter`: with RETAIN 1, and the identifier of that
    /// subscription alone. `None` if its client may not read the topic, or has
    /// left.
    #[must_use]
    pub fn broker_message_to(
        &self,
        (session, filter): (SessionId, &SharedBytes),
        topic: &SharedBytes,
        payload: &SharedBytes,
    ) -> Option<LiveQos0Batch> {
        let target = self.broker_target((session, None), true)?;
        if !self.may_read(session, topic.as_slice()) {
            return None;
        }
        let &route = self.route_by_key.get(&(session, filter.clone()))?;
        let id = self.routes.as_slice()[route].identifier;
        let copies = CopyProperties {
            identifiers: id.and_then(|id| ReceiverIds::new(alloc::vec![(session, id)]).ok()?),
            ..CopyProperties::default()
        };
        self.broker_batch((topic, payload, copies), true, alloc::vec![target])
    }

    /// `session`, if its client is connected.
    fn broker_target(
        &self,
        (session, group): (SessionId, Option<GroupCopy>),
        retain: bool,
    ) -> Option<LiveQos0Target> {
        self.connection_of(session)?;
        Some(LiveQos0Target {
            target: session,
            connection: self.live_connection(session),
            retain,
            group,
        })
    }

    fn broker_batch(
        &self,
        (topic, payload, properties): (&SharedBytes, &SharedBytes, CopyProperties),
        present: bool,
        targets: Vec<LiveQos0Target>,
    ) -> Option<LiveQos0Batch> {
        let message = LiveMessage {
            access_revision: self.access_revision(),
            origin: LiveOrigin::Broker { present },
            topic: topic.clone(),
            payload: payload.clone(),
            expiry: None,
            properties,
        };
        (!targets.is_empty()).then_some(LiveQos0Batch { message, targets })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TopicOutcome {
    /// Applied completely; any resulting effects are queued in the owner's outbox.
    Applied,
    NeedCapacity(CapacityNeed),
    /// Refused because an identity counter or outbox reservation table ran out.
    Exhausted(Exhaustion),
    /// Internal invariant violation.
    Fatal(CoreFault),
}

impl Owner {
    /// Plan and queue a publication generated by the broker.
    pub fn step_topic(&mut self, batch: &LiveQos0Batch) -> TopicOutcome {
        self.last_observed_puback_ignored = false;
        self.last_step_may_unblock_work = false;
        self.last_step_absorbed = false;
        self.last_inline_ready_target = None;
        if !self.last_inline_ready_extra.is_empty() {
            self.last_inline_ready_extra.clear();
        }

        let Ok(next_revision) = self.revision.checked_next() else {
            return TopicOutcome::Exhausted(Exhaustion::IdentityCounter);
        };
        let mut draft = self.new_draft();
        let outcome = (|| {
            let targets = batch.targets.iter().copied();
            let count = batch.targets.len();
            let live = match self.plan_live(batch.message.clone(), targets, count, &mut draft) {
                Ok(live) => live,
                Err(stop) => return Self::topic_stop(stop),
            };

            if let Err(need) = self.check_receipt_effect_headroom(draft.effects.count) {
                return TopicOutcome::NeedCapacity(need);
            }
            let reservation = match self.reserve_outbox_effects(draft.effects.count) {
                Ok(r) => r,
                Err(refusal) => return Self::topic_reservation_refused(refusal),
            };
            if let Err(fault) = self.apply_live(live) {
                if let Some(key) = reservation {
                    let _ = self.outbox.release(key);
                }
                return TopicOutcome::Fatal(fault);
            }
            self.counters = draft.counters;
            self.revision = next_revision;

            if let Some(key) = reservation {
                for effect in draft.effects.items[..draft.effects.count]
                    .iter_mut()
                    .filter_map(Option::take)
                {
                    if self.outbox.publish(key, effect).is_err() {
                        return TopicOutcome::Fatal(CoreFault::ReservationOverrun);
                    }
                }
                draft.effects.count = 0;
            }
            TopicOutcome::Applied
        })();
        self.return_scratch_effects(draft.effects);
        outcome
    }

    fn topic_stop(stop: Stop) -> TopicOutcome {
        match stop {
            Stop::Need(need) => TopicOutcome::NeedCapacity(need),
            Stop::Exhausted(ex) => TopicOutcome::Exhausted(ex),
            Stop::Fatal(fault) => TopicOutcome::Fatal(fault),
        }
    }

    fn topic_reservation_refused(refusal: ReserveRefused) -> TopicOutcome {
        match refusal {
            ReserveRefused::Need(need) => TopicOutcome::NeedCapacity(need),
            ReserveRefused::LargerThanBox {
                requested,
                capacity,
            } => TopicOutcome::Fatal(CoreFault::BoxTooSmall {
                requested,
                capacity,
            }),
            ReserveRefused::TableExhausted => TopicOutcome::Exhausted(Exhaustion::ReservationTable),
        }
    }
}
