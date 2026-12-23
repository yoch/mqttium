//! What the recipes of a publication have in common, for the one function that
//! stages them.
use std::sync::Arc;

use mqttiumd_contract::capacity::References;
use mqttiumd_contract::command::{
    AdmitPublication, Costs, DeliveryCause, ExpiringAdmission, InlineClaim, PayloadRef, Recipe,
    Target,
};
use mqttiumd_contract::ids::{
    DeliveryId, ExchangeId, InboundPacketId, OperationId, PublicationId, RequestId, Revision,
    SessionId,
};
use mqttiumd_contract::message_expiry::MessageExpiry;
use mqttiumd_contract::packet::{Qos, SharedBytes};
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::retained::{RetainMask, RetainedQos0};
use mqttiumd_contract::wide::{WideAdmit, WideRetainedQos0, WideTargets};
use mqttiumd_store_api::Kept;

/// What a publication admits, whatever the kind of its recipe.
#[derive(Clone, Copy)]
pub(super) struct Admission<'a> {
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
    pub claims: &'a [InlineClaim],
    pub kept: Kept,
}

/// The targets of an admission.
#[derive(Clone, Copy)]
pub(super) enum Targets<'a> {
    /// Each with its delivery, and the RETAIN flags of the copies.
    Listed(&'a [Target], Option<&'a RetainMask>),
    /// The index of a delivery is the place of its target.
    Packed(&'a WideTargets),
}

impl Targets<'_> {
    pub fn len(self) -> usize {
        match self {
            Self::Listed(targets, _) => targets.len(),
            Self::Packed(targets) => targets.len(),
        }
    }

    /// The target at `index` and the RETAIN flag of its copy.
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
    /// Will, whose intent says the rest.
    pub fn of(recipe: &'a Recipe) -> Option<Self> {
        Some(match recipe {
            Recipe::AnnotatedPublication(value) => Self {
                properties: Some(&value.properties),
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

    /// The same message, of which `kept` is kept: no copy unless it is whole.
    pub fn keeping(self, kept: Kept) -> Self {
        if kept == Kept::Whole {
            return self;
        }
        let value = self.payload.length.get() > 0;
        Self {
            targets: Targets::Listed(&[], None),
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
            claims: &[],
            kept: Kept::Whole,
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
            claims: &[],
            kept: Kept::Whole,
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
            claims: &[],
            kept: Kept::Whole,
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
            claims: &[],
            kept: Kept::Whole,
        }
    }
}
