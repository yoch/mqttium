//! What the recipes of a publication have in common, for the one function of a
//! store that executes them.
use alloc::sync::Arc;

use crate::capacity::References;
use crate::command::{
    AdmitPublication, Costs, DeliveryCause, ExpiringAdmission, InlineClaim, PayloadRef, Recipe,
    Target,
};
use crate::ids::{
    DeliveryId, ExchangeId, InboundPacketId, OperationId, PublicationId, RequestId, Revision,
    SessionId,
};
use crate::message_digest::MessageDigest;
use crate::message_expiry::{MessageExpiry, MessageTime};
use crate::outcome::{CommitFacts, RejectReason};
use crate::packet::{Qos, SharedBytes};
use crate::properties::PublishProperties;
use crate::retained::{RetainMask, RetainedQos0};
use crate::subscription_id::{ReceiverIds, SubscriptionIds};
use crate::wide::{Wide, WideAdmit, WideRetainedQos0, WideTargets, WideWill};
use crate::will::{WillIntent, WillPublication};

/// What a publication admits, whatever the kind of its recipe.
#[derive(Clone, Copy)]
pub struct Admission<'a> {
    pub expiry: Option<MessageExpiry>,
    pub properties: Option<&'a Arc<PublishProperties>>,
    pub operation: OperationId,
    pub request: Option<RequestId>,
    /// A Will's frozen ClientID and owner; None for a client's PUBLISH.
    pub will_source: Option<(&'a [u8], Option<&'a SharedBytes>)>,
    pub publication: PublicationId,
    pub source_session: SessionId,
    pub source_revision: Revision,
    pub inbound: Option<(InboundPacketId, ExchangeId)>,
    pub route_revision: Revision,
    pub qos: Qos,
    pub retain: bool,
    /// It is, or clears, the retained message of its topic.
    pub retained: bool,
    pub topic: &'a SharedBytes,
    pub payload: PayloadRef,
    pub costs: Costs,
    pub targets: Targets<'a>,
    /// The Subscription Identifiers of the targets, by their index.
    pub identifiers: Option<&'a ReceiverIds<u32>>,
    pub claims: &'a [InlineClaim],
    pub kept: Kept,
    /// `Command::digest`.
    pub digest: Option<MessageDigest>,
}

/// The targets of an admission.
#[derive(Clone, Copy)]
pub enum Targets<'a> {
    /// Each with its delivery, and the RETAIN flags of the copies.
    Listed(&'a [Target], Option<&'a RetainMask>),
    /// The index of a delivery is the place of its target.
    Packed(&'a WideTargets),
}

impl<'a> Targets<'a> {
    #[must_use]
    pub fn len(self) -> usize {
        match self {
            Self::Listed(targets, _) => targets.len(),
            Self::Packed(targets) => targets.len(),
        }
    }

    #[must_use]
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Those listed one by one, the only ones that a claim may come with or
    /// that name their delivery.
    #[must_use]
    pub fn listed(self) -> &'a [Target] {
        match self {
            Self::Listed(targets, _) => targets,
            Self::Packed(_) => &[],
        }
    }

    /// The targets of `publication`, each with the RETAIN flag of its copy.
    pub fn iter(self, publication: PublicationId) -> impl Iterator<Item = (Target, bool)> + 'a {
        (0..self.len()).filter_map(move |index| self.get(publication, index))
    }

    /// The target at `index` and the RETAIN flag of its copy.
    #[must_use]
    pub fn get(self, publication: PublicationId, index: usize) -> Option<(Target, bool)> {
        match self {
            Self::Listed(targets, mask) => {
                let retain = mask.is_some_and(|mask| mask.is_set(index));
                targets.get(index).map(|target| (*target, retain))
            }
            Self::Packed(targets) => {
                let target = targets.get(index)?;
                let listed = Target {
                    session: target.session,
                    session_revision: target.session_revision,
                    delivery: DeliveryId {
                        publication,
                        index: u32::try_from(index).ok()?,
                    },
                    effective_qos: target.effective_qos,
                    cause: DeliveryCause::LiveExact,
                };
                Some((listed, target.retain))
            }
        }
    }
}

impl<'a> Admission<'a> {
    /// What `recipe` admits: None if it is not a publication, or that of a
    /// Will, whose intent says the rest ([`WillMessage`]).
    #[must_use]
    pub fn of(recipe: &'a Recipe) -> Option<Self> {
        Some(match recipe {
            Recipe::WithIdentifiers(value) => Self {
                identifiers: Some(&value.identifiers),
                ..Self::of(&value.inner)?
            },
            Recipe::AnnotatedPublication(value) => Self {
                properties: Some(&value.properties),
                ..Self::of(&value.inner)?
            },
            Recipe::WithClaims(value) => Self {
                claims: value.claims.as_slice(),
                ..Self::of(&value.inner)?
            },
            Recipe::ExpiringPublication(value) => Self {
                expiry: Some(value.expiry),
                ..match &value.admission {
                    ExpiringAdmission::Qos12(value) => Self::qos12(
                        &value.admission,
                        value.admission.retain.then_some(&value.retain_targets),
                    ),
                    ExpiringAdmission::Qos0(value) => Self::qos0(value),
                    ExpiringAdmission::WideQos12(value) => Self::wide(value),
                    ExpiringAdmission::WideQos0(value) => Self::wide_qos0(value),
                }
            },
            Recipe::AdmitPublication(value) => Self::qos12(value, None),
            Recipe::ClaimedPublication(value) => Self {
                claims: core::slice::from_ref(&value.claim),
                ..Self::qos12(&value.admission, None)
            },
            Recipe::MultiClaimedPublication(value) => Self {
                claims: value.claims.as_slice(),
                ..Self::qos12(&value.admission, None)
            },
            Recipe::RetainedPublication(value) => {
                Self::qos12(&value.admission, Some(&value.retain_targets))
            }
            Recipe::RetainedQos0(value) => Self::qos0(value),
            Recipe::WideAdmit(value) => Self::wide(value),
            Recipe::WideRetainedQos0(value) => Self::wide_qos0(value),
            _ => return None,
        })
    }

    /// What the message says, `payload` being its bytes.
    #[must_use]
    pub fn digest_of(&self, payload: &[u8]) -> MessageDigest {
        self.digest.unwrap_or_else(|| {
            let properties = self.properties.map(Arc::as_ref);
            MessageDigest::new(self.topic.as_slice(), payload, self.retain, properties)
        })
    }

    /// The Subscription Identifiers of the copy of the target at `index`.
    #[must_use]
    pub fn ids(&self, index: u32) -> Option<SubscriptionIds> {
        self.identifiers.and_then(|ids| ids.of(index))
    }

    /// The same message, of which `kept` is kept: no copy unless it is whole.
    pub fn keeping(self, kept: Kept) -> Self {
        if kept == Kept::Whole {
            return self;
        }
        let value = self.payload.length.get() > 0;
        Self {
            targets: Targets::Listed(&[], None),
            identifiers: None,
            claims: &[],
            costs: Costs {
                references: References::new(value.into()),
                ..self.costs
            },
            kept,
            ..self
        }
    }

    fn qos12(value: &'a AdmitPublication, retained: Option<&'a RetainMask>) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: value.operation,
            request: Some(value.request),
            will_source: None,
            publication: value.publication,
            source_session: value.source.session,
            source_revision: value.source.session_revision,
            inbound: Some((value.source.packet_id, value.source.exchange)),
            route_revision: value.route_revision,
            qos: value.qos,
            retain: value.retain,
            retained: retained.is_some(),
            topic: &value.topic,
            payload: value.payload,
            costs: value.costs,
            targets: Targets::Listed(value.targets.as_slice(), retained),
            identifiers: None,
            claims: &[],
            kept: Kept::Whole,
            digest: None,
        }
    }

    fn qos0(value: &'a RetainedQos0) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: value.operation,
            request: Some(value.request),
            will_source: None,
            publication: value.publication,
            source_session: value.session,
            source_revision: value.session_revision,
            inbound: None,
            route_revision: value.route_revision,
            qos: Qos::AtMostOnce,
            retain: true,
            retained: true,
            topic: &value.topic,
            payload: value.payload,
            costs: value.costs,
            targets: Targets::Listed(value.targets.as_slice(), Some(&value.retain_targets)),
            identifiers: None,
            claims: &[],
            kept: Kept::Whole,
            digest: None,
        }
    }

    fn wide(value: &'a WideAdmit) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: value.operation,
            request: Some(value.request),
            will_source: None,
            publication: value.publication,
            source_session: value.source.session,
            source_revision: value.source.session_revision,
            inbound: Some((value.source.packet_id, value.source.exchange)),
            route_revision: value.route_revision,
            qos: value.qos,
            retain: value.retain,
            retained: value.retain,
            topic: &value.message.topic,
            payload: value.message.payload,
            costs: value.message.costs,
            targets: Targets::Packed(&value.message.targets),
            identifiers: None,
            claims: &[],
            kept: Kept::Whole,
            digest: None,
        }
    }

    fn wide_qos0(value: &'a WideRetainedQos0) -> Self {
        Self {
            expiry: None,
            properties: None,
            operation: value.operation,
            request: Some(value.request),
            will_source: None,
            publication: value.publication,
            source_session: value.session,
            source_revision: value.session_revision,
            inbound: None,
            route_revision: value.route_revision,
            qos: Qos::AtMostOnce,
            retain: true,
            retained: true,
            topic: &value.message.topic,
            payload: value.message.payload,
            costs: value.message.costs,
            targets: Targets::Packed(&value.message.targets),
            identifiers: None,
            claims: &[],
            kept: Kept::Whole,
            digest: None,
        }
    }
}

/// The message of a Will, to however many targets.
pub struct WillMessage<'a> {
    pub operation: OperationId,
    pub will: OperationId,
    pub now: MessageTime,
    pub publication: PublicationId,
    route_revision: Revision,
    retain: bool,
    topic: &'a SharedBytes,
    payload: PayloadRef,
    costs: Costs,
    targets: Targets<'a>,
    identifiers: Option<&'a ReceiverIds<u32>>,
    claims: &'a [InlineClaim],
}

impl<'a> From<&'a WillPublication> for WillMessage<'a> {
    fn from(value: &'a WillPublication) -> Self {
        Self {
            operation: value.operation,
            will: value.will,
            now: value.now,
            publication: value.publication,
            route_revision: value.route_revision,
            retain: value.live_retain.is_some(),
            topic: &value.topic,
            payload: value.payload,
            costs: value.costs,
            targets: Targets::Listed(value.targets.as_slice(), value.live_retain.as_ref()),
            identifiers: None,
            claims: &[],
        }
    }
}

impl<'a> From<&'a WideWill> for WillMessage<'a> {
    fn from(value: &'a WideWill) -> Self {
        Self {
            operation: value.operation,
            will: value.will,
            now: value.now,
            publication: value.publication,
            route_revision: value.route_revision,
            retain: value.retain,
            topic: &value.message.topic,
            payload: value.message.payload,
            costs: value.message.costs,
            targets: Targets::Packed(&value.message.targets),
            identifiers: None,
            claims: &[],
        }
    }
}

impl<'a> WillMessage<'a> {
    /// The Will that `recipe` publishes: None if it is not one's.
    #[must_use]
    pub fn of(recipe: &'a Recipe) -> Option<Self> {
        Some(match recipe {
            Recipe::WithIdentifiers(value) => Self {
                identifiers: Some(&value.identifiers),
                ..Self::of(&value.inner)?
            },
            Recipe::WithClaims(value) => Self {
                claims: value.claims.as_slice(),
                ..Self::of(&value.inner)?
            },
            Recipe::WillPublication(value) => value.into(),
            Recipe::WideWill(value) => value.into(),
            _ => return None,
        })
    }

    /// What it admits as the message of `intent`, with `payload`: None if it
    /// is not that message, or not due.
    #[must_use]
    pub fn admission(
        &self,
        intent: &'a WillIntent,
        payload: Option<&SharedBytes>,
    ) -> Option<Admission<'a>> {
        let (spec, targets) = (&intent.spec, self.targets);
        let is_the_message = intent.state.is_due(self.now.logical)
            // A receiver gets the Will at most at the QoS its client asked for.
            && targets
                .iter(self.publication)
                .all(|(target, _)| target.effective_qos <= spec.qos)
            // A refused retained Will goes to nobody, and is not retained.
            && (self.retain == spec.retain || (!self.retain && targets.is_empty()))
            && *self.topic == spec.topic
            && payload == Some(&spec.payload)
            && self.payload.length.get() == spec.payload.len() as u64;
        is_the_message.then(|| Admission {
            expiry: intent.lifetime(self.now),
            properties: spec.properties.message.as_ref(),
            operation: self.operation,
            request: None,
            will_source: Some((intent.client_id.as_slice(), intent.owner.as_ref())),
            publication: self.publication,
            source_session: intent.session,
            source_revision: Revision::new(0),
            inbound: None,
            route_revision: self.route_revision,
            qos: spec.qos,
            retain: self.retain,
            retained: self.retain,
            topic: self.topic,
            payload: self.payload,
            costs: self.costs,
            targets,
            identifiers: self.identifiers,
            claims: self.claims,
            kept: Kept::Whole,
            digest: None,
        })
    }
}

/// What a store keeps of a retained message at QoS 0. Its clients may have
/// read it already, so a lack of room refuses less and less of it, and never
/// leaves the value before it ([MQTT-3.3.1-7] of MQTT 3.1.1, [MQTT-3.3.1-5]
/// of MQTT 5).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kept {
    /// Its value and its copies.
    Whole,
    /// Its value.
    Value,
    /// Nothing: its topic has no retained value.
    Nothing,
}

impl Kept {
    /// What to try next when `reason` refuses to keep this of the message of
    /// `recipe`. `None`: the refusal stands.
    #[must_use]
    pub fn less(self, recipe: &Recipe, reason: RejectReason) -> Option<Self> {
        let RejectReason::CapacityExceeded(_) = reason else {
            return None;
        };
        let payload = match recipe.wide() {
            Some(Wide::RetainedQos0(value)) => value.message.payload,
            _ => recipe.retained_qos0()?.payload,
        };
        match self {
            Self::Whole if payload.length.get() > 0 => Some(Self::Value),
            Self::Whole | Self::Value => Some(Self::Nothing),
            Self::Nothing => None,
        }
    }

    /// The facts of a message at QoS 0 of which this is kept.
    #[must_use]
    pub const fn facts(self, publication: PublicationId) -> CommitFacts {
        match self {
            Self::Whole => CommitFacts::RetainedQos0Stored { publication },
            Self::Value | Self::Nothing => CommitFacts::RetainedQos0Short {
                publication,
                value: matches!(self, Self::Value),
            },
        }
    }
}
