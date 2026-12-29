//! What the recipes of a publication admit, whatever their kind.
use super::*;
use mqttiumd_contract::command::{Costs, DeliveryCause, PayloadRef, Target};
use mqttiumd_contract::ids::{ExchangeId, InboundPacketId, RequestId};
use mqttiumd_contract::message_digest::MessageDigest;
use mqttiumd_contract::properties::PublishProperties;
use mqttiumd_contract::retained::{RetainMask, RetainedQos0};
use mqttiumd_contract::subscription_id::ReceiverIds;
use mqttiumd_contract::wide::{WideAdmit, WideRetainedQos0, WideTargets};

pub(super) struct Admission<'a> {
    pub expiry: Option<MessageExpiry>,
    pub properties: Option<&'a std::sync::Arc<PublishProperties>>,
    pub operation: OperationId,
    pub request: Option<RequestId>,
    /// A Will's frozen ClientID and owner; None for a client's PUBLISH.
    pub will_source: Option<(&'a [u8], Option<&'a SharedBytes>)>,
    /// What was held before the Will it was left the account.
    pub before: Option<Accounts>,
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
    /// Each with the RETAIN flag of its copy.
    pub targets: Vec<(Target, bool)>,
    /// The Subscription Identifiers of the targets, by their place in the list.
    pub identifiers: Option<&'a ReceiverIds<u32>>,
    pub claims: &'a [InlineClaim],
    pub kept: Kept,
}

impl Admission<'_> {
    /// What the message says, made from what the log reads back at a start.
    pub fn digest(&self, payload: &[u8]) -> MessageDigest {
        let properties = self.properties.map(AsRef::as_ref);
        MessageDigest::new(self.topic.as_slice(), payload, self.retain, properties)
    }

    /// The same message at QoS 0, of which `kept` is kept: no copy.
    pub fn keeping(self, kept: Kept) -> Self {
        let value = self.payload.length.get() > 0;
        Self {
            targets: Vec::new(),
            identifiers: None,
            costs: Costs {
                references: References::new(u64::from(value)),
                ..self.costs
            },
            kept,
            ..self
        }
    }
}

pub(super) fn listed(targets: &[Target], mask: Option<&RetainMask>) -> Vec<(Target, bool)> {
    let retain = |index| mask.is_some_and(|mask| mask.is_set(index));
    let targets = targets.iter().enumerate();
    targets.map(|(index, t)| (*t, retain(index))).collect()
}

/// The place of a target in the packed list is the index of its delivery.
pub(super) fn packed(publication: PublicationId, targets: &WideTargets) -> Vec<(Target, bool)> {
    let listed = |(index, target): (u32, mqttiumd_contract::wide::WideTarget)| {
        let delivery = DeliveryId { publication, index };
        let listed = Target {
            session: target.session,
            session_revision: target.session_revision,
            delivery,
            effective_qos: target.effective_qos,
            cause: DeliveryCause::LiveExact,
        };
        (listed, target.retain)
    };
    (0..).zip(targets.iter()).map(listed).collect()
}

/// None for a recipe that is not a publication, or for that of a Will, whose
/// intent says the rest.
pub(super) fn admission(recipe: &Recipe) -> Option<Admission<'_>> {
    Some(match recipe {
        Recipe::WithIdentifiers(value) => Admission {
            identifiers: Some(&value.identifiers),
            ..admission(&value.inner)?
        },
        Recipe::AnnotatedPublication(value) => Admission {
            properties: Some(&value.properties),
            ..admission(&value.inner)?
        },
        Recipe::WithClaims(value) => Admission {
            claims: value.claims.as_slice(),
            ..admission(&value.inner)?
        },
        Recipe::ExpiringPublication(value) => Admission {
            expiry: Some(value.expiry),
            ..match &value.admission {
                ExpiringAdmission::Qos12(value) => {
                    let mask = Some(&value.retain_targets);
                    qos12(&value.admission, mask.filter(|_| value.admission.retain))
                }
                ExpiringAdmission::Qos0(value) => qos0(value),
                ExpiringAdmission::WideQos12(value) => wide(value),
                ExpiringAdmission::WideQos0(value) => wide_qos0(value),
            }
        },
        Recipe::AdmitPublication(value) => qos12(value, None),
        Recipe::ClaimedPublication(value) => Admission {
            claims: core::slice::from_ref(&value.claim),
            ..qos12(&value.admission, None)
        },
        Recipe::MultiClaimedPublication(value) => Admission {
            claims: value.claims.as_slice(),
            ..qos12(&value.admission, None)
        },
        Recipe::RetainedPublication(value) => qos12(&value.admission, Some(&value.retain_targets)),
        Recipe::RetainedQos0(value) => qos0(value),
        Recipe::WideAdmit(value) => wide(value),
        Recipe::WideRetainedQos0(value) => wide_qos0(value),
        _ => return None,
    })
}

fn qos12<'a>(value: &'a AdmitPublication, retained: Option<&RetainMask>) -> Admission<'a> {
    Admission {
        expiry: None,
        properties: None,
        operation: value.operation,
        request: Some(value.request),
        will_source: None,
        before: None,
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
        targets: listed(value.targets.as_slice(), retained),
        identifiers: None,
        claims: &[],
        kept: Kept::Whole,
    }
}

fn qos0(value: &RetainedQos0) -> Admission<'_> {
    Admission {
        expiry: None,
        properties: None,
        operation: value.operation,
        request: Some(value.request),
        will_source: None,
        before: None,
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
        targets: listed(value.targets.as_slice(), Some(&value.retain_targets)),
        identifiers: None,
        claims: &[],
        kept: Kept::Whole,
    }
}

fn wide(value: &WideAdmit) -> Admission<'_> {
    Admission {
        expiry: None,
        properties: None,
        operation: value.operation,
        request: Some(value.request),
        will_source: None,
        before: None,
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
        targets: packed(value.publication, &value.message.targets),
        identifiers: None,
        claims: &[],
        kept: Kept::Whole,
    }
}

fn wide_qos0(value: &WideRetainedQos0) -> Admission<'_> {
    Admission {
        expiry: None,
        properties: None,
        operation: value.operation,
        request: Some(value.request),
        will_source: None,
        before: None,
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
        targets: packed(value.publication, &value.message.targets),
        identifiers: None,
        claims: &[],
        kept: Kept::Whole,
    }
}
