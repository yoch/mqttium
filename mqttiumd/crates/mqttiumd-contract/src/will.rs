//! Durable Will intentions (QoS 0, 1 or 2), independent of their source session.
//! The installing Open OperationId is the never-reused occurrence identity.
use crate::capacity::BoundedVec;
use crate::command::{Costs, DeliveryCause, PayloadRef, Reader, RecipeError, Target};
use crate::ids::{DeliveryId, OperationId, PayloadId, PublicationId, Revision, SessionId};
use crate::message_expiry::{MessageExpiry, MessageTime, NANOS_PER_SECOND};
use crate::packet::{Qos, SharedBytes};
use crate::properties::PublishProperties;
use crate::retained::{LEGACY_MAX_TARGETS, MAX_RETAIN_MASK_TARGETS, RetainMask};
use crate::session::SessionExpiry;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;

pub const MAX_WILL_TOPIC_BYTES: usize = crate::topic::MAX_TOPIC_BYTES;
/// Bound of a Will payload: a CONNECT carries no more.
pub const MAX_WILL_PAYLOAD_BYTES: usize = 65_535;
/// The most bytes that the properties of the message of a Will take in its
/// CONNECT: as many as its payload.
pub const MAX_WILL_PROPERTY_BYTES: usize = MAX_WILL_PAYLOAD_BYTES;
/// The most Wills that one read gives: half of what one commit takes, or less.
/// The next read waits for the first answer to each, so the publications have
/// at least half of each commit when they are there to fill it.
pub const MAX_WILLS_READ: u32 = 32;

/// What the Will Properties of a CONNECT ask.
#[derive(Clone, PartialEq, Eq, Default)]
pub struct WillProperties {
    /// Will Delay Interval, in seconds: 0 without it.
    pub delay: u32,
    /// Message Expiry Interval, in seconds. It is counted from the publication of
    /// the Will.
    pub expiry: Option<u32>,
    /// Those that its message has when it is published.
    pub message: Option<Arc<PublishProperties>>,
}

impl WillProperties {
    /// The bytes they take in a recipe.
    fn encoded_len(&self) -> usize {
        let message = self.message.as_ref();
        14 + message.map_or(0, |message| message.canonical_len())
    }

    /// The bytes of the properties of the message.
    #[must_use]
    pub fn message_len(&self) -> usize {
        (self.message.as_ref()).map_or(0, |message| message.canonical_len())
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.delay.to_be_bytes());
        out.push(u8::from(self.expiry.is_some()));
        out.extend_from_slice(&self.expiry.unwrap_or(0).to_be_bytes());
        out.push(u8::from(self.message.is_some()));
        out.extend_from_slice(&(self.message_len() as u32).to_be_bytes());
        if let Some(message) = &self.message {
            // `WillSpec::check` has accepted them.
            let _ = message.encode_canonical(out);
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let delay = r.u32()?;
        let expires = r.boolean("will_expiry")?;
        let expiry = r.u32()?;
        if !expires && expiry != 0 {
            return Err(RecipeError::InvalidField("will_expiry"));
        }
        let message = r.boolean("will_properties")?;
        let length =
            usize::try_from(r.u32()?).map_err(|_| RecipeError::InvalidField("will_properties"))?;
        let bytes = r.take(length)?;
        if message == bytes.is_empty() {
            return Err(RecipeError::InvalidField("will_properties"));
        }
        Ok(Self {
            delay,
            expiry: expires.then_some(expiry),
            message: message
                .then(|| PublishProperties::decode_canonical(bytes).map(Arc::new))
                .transpose()?,
        })
    }
}

/// `qos` is the Will QoS the client asked for. The action5/7 Open forms carry
/// QoS 1 only, and only action9 carries properties.
#[derive(Clone, PartialEq, Eq)]
pub struct WillSpec {
    pub retain: bool,
    pub qos: Qos,
    pub topic: SharedBytes,
    pub payload: SharedBytes,
    pub properties: WillProperties,
}
impl fmt::Debug for WillSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WillSpec")
            .field("retain", &self.retain)
            .field("qos", &self.qos)
            .field("topic_bytes", &self.topic.len())
            .field("payload_bytes", &self.payload.len())
            .field("delay", &self.properties.delay)
            .field("expiry", &self.properties.expiry)
            .field("property_bytes", &self.properties.message_len())
            .finish()
    }
}
impl WillSpec {
    pub fn check(&self) -> Result<(), RecipeError> {
        if self.topic.is_empty()
            || self.topic.len() > MAX_WILL_TOPIC_BYTES
            || !crate::topic::valid_name(self.topic.as_slice())
        {
            return Err(RecipeError::InvalidField("will_topic"));
        }
        if self.payload.len() > MAX_WILL_PAYLOAD_BYTES {
            return Err(RecipeError::InvalidField("will_payload"));
        }
        if let Some(message) = &self.properties.message {
            if message.is_empty() || message.wire_len() > MAX_WILL_PROPERTY_BYTES {
                return Err(RecipeError::InvalidField("will_properties"));
            }
            message.check()?;
        }
        Ok(())
    }
    /// The bytes of its fields without a fixed length.
    pub(crate) fn varying(&self) -> usize {
        self.topic.len() + self.payload.len() + self.properties.encoded_len()
    }
    /// The one instant at which a Will is due, once its connection has ended at
    /// `observed_at` and its session lasts for `expiry` more: when its delay has
    /// passed or its session ends, whichever comes first (MQTT 5, 3.1.3.2.2).
    #[must_use]
    pub fn due(&self, observed_at: u64, expiry: SessionExpiry) -> u64 {
        due(self.properties.delay, observed_at, expiry)
    }
    pub(crate) fn encode(&self, out: &mut Vec<u8>, properties: bool) {
        out.extend_from_slice(&(self.topic.len() as u16).to_be_bytes());
        out.extend_from_slice(self.topic.as_slice());
        out.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        out.extend_from_slice(self.payload.as_slice());
        if properties {
            self.properties.encode(out);
        }
    }
    /// The topic, the payload and the `properties`, if the form has them; the QoS
    /// is the caller's (QoS 1 until the caller says otherwise).
    pub(crate) fn decode(
        r: &mut Reader<'_>,
        retain: bool,
        properties: bool,
    ) -> Result<Self, RecipeError> {
        let n = usize::from(r.u16()?);
        if n > MAX_WILL_TOPIC_BYTES {
            return Err(RecipeError::InvalidField("will_topic"));
        }
        let topic = SharedBytes::copy_from(r.take(n)?, MAX_WILL_TOPIC_BYTES)
            .map_err(|_| RecipeError::AllocationFailed)?;
        let n = usize::try_from(r.u32()?).map_err(|_| RecipeError::InvalidField("will_payload"))?;
        if n > MAX_WILL_PAYLOAD_BYTES {
            return Err(RecipeError::InvalidField("will_payload"));
        }
        let payload = SharedBytes::copy_from(r.take(n)?, MAX_WILL_PAYLOAD_BYTES)
            .map_err(|_| RecipeError::AllocationFailed)?;
        let value = Self {
            retain,
            qos: Qos::AtLeastOnce,
            topic,
            payload,
            properties: if properties {
                WillProperties::decode(r)?
            } else {
                WillProperties::default()
            },
        };
        value.check()?;
        Ok(value)
    }
}

/// [`WillSpec::due`], of a Will with this `delay`.
#[must_use]
pub fn due(delay: u32, observed_at: u64, expiry: SessionExpiry) -> u64 {
    let wait = match expiry {
        SessionExpiry::OnDisconnect => 0,
        SessionExpiry::After(lasts) => delay.min(lasts),
        SessionExpiry::Never => delay,
    };
    observed_at.saturating_add(u64::from(wait).saturating_mul(NANOS_PER_SECOND))
}

/// The time of a Will that waits for nothing: its session ended.
pub const AT_ONCE: u64 = 0;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WillState {
    /// Its client is connected.
    Armed,
    /// To publish from this instant on, in the broker's time. It is fixed once,
    /// when the connection ends, and only the end of the session brings it
    /// nearer.
    Due(u64),
}

impl WillState {
    /// Whether it may be published at `now`.
    #[must_use]
    pub const fn is_due(self, now: u64) -> bool {
        matches!(self, Self::Due(at) if at <= now)
    }
}
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct WillIntent {
    pub id: OperationId,
    pub session: SessionId,
    /// MQTT No Local compares this frozen ClientID even after source cleanup.
    pub client_id: SharedBytes,
    /// The user of the Open that installed it; None is the shared anonymous
    /// principal. A retained Will records it as its producer's owner.
    pub owner: Option<SharedBytes>,
    pub spec: WillSpec,
    pub state: WillState,
}

impl WillIntent {
    /// Whether an Open at `now` that resumes `resumed` takes it back: it is of
    /// that very session and its time has not come (MQTT-3.1.3-9).
    #[must_use]
    pub fn is_taken_back(&self, resumed: Option<SessionId>, now: u64) -> bool {
        resumed == Some(self.session) && matches!(self.state, WillState::Due(at) if now < at)
    }

    /// The lifetime of its message, published at `now`.
    #[must_use]
    pub fn lifetime(&self, now: MessageTime) -> Option<MessageExpiry> {
        let interval = self.spec.properties.expiry?;
        Some(MessageExpiry {
            observed: now,
            interval,
        })
    }
}

/// Kind17 (nonretained) or kind18 (retained) for up to 16 targets, or kind22
/// for 17..=1024 targets: conditional consumption of one intent that is due at
/// `now` and atomic publication admission.
/// No MQTT inbound Packet Identifier or fabricated exchange is required.
#[derive(PartialEq, Eq, Debug)]
pub struct WillPublication {
    pub operation: OperationId,
    pub will: OperationId,
    /// The instant of the publication, from which the lifetime of its message is
    /// counted.
    pub now: MessageTime,
    pub publication: PublicationId,
    pub route_revision: Revision,
    pub topic: SharedBytes,
    pub payload: PayloadRef,
    pub costs: Costs,
    /// By ascending session, which has one for each of its copies.
    pub targets: BoundedVec<Target>,
    /// Present for a retained Will. Bit i preserves RETAIN on live target i.
    pub live_retain: Option<RetainMask>,
}
impl WillPublication {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        if !crate::topic::valid_name(self.topic.as_slice())
            || self.payload.length.get() > MAX_WILL_PAYLOAD_BYTES as u64
        {
            return Err(RecipeError::InvalidField("will_publication"));
        }
        if self.targets.len() > MAX_RETAIN_MASK_TARGETS {
            return Err(RecipeError::InvalidField("will_targets"));
        }
        if let Some(mask) = &self.live_retain {
            mask.check(self.targets.len(), "will_live_retain")?;
        }
        let mut last = None;
        for (index, target) in self.targets.as_slice().iter().enumerate() {
            if target.delivery
                != (DeliveryId {
                    publication: self.publication,
                    index: index as u32,
                })
                || target.cause != DeliveryCause::LiveExact
                || last.is_some_and(|last| last > target.session)
            {
                return Err(RecipeError::InvalidField("will_targets"));
            }
            last = Some(target.session);
        }
        Ok(())
    }
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        let wide = self.targets.len() > LEGACY_MAX_TARGETS;
        out.push(if wide {
            22
        } else if self.live_retain.is_some() {
            18
        } else {
            17
        });
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.will.to_be_bytes());
        self.now.encode(out);
        out.extend_from_slice(&self.publication.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
        out.extend_from_slice(&(self.topic.len() as u16).to_be_bytes());
        out.extend_from_slice(self.topic.as_slice());
        out.extend_from_slice(&self.payload.id.to_be_bytes());
        out.extend_from_slice(&self.payload.length.get().to_be_bytes());
        for n in [
            self.costs.payload_bytes.get(),
            self.costs.references.get(),
            self.costs.exchange_slots.get(),
            self.costs.receipt_slots.get(),
        ] {
            out.extend_from_slice(&n.to_be_bytes());
        }
        if wide {
            out.extend_from_slice(&(self.targets.len() as u16).to_be_bytes());
        } else {
            out.push(self.targets.len() as u8);
        }
        for target in self.targets.as_slice() {
            out.extend_from_slice(&target.session.to_be_bytes());
            out.extend_from_slice(&target.session_revision.to_be_bytes());
            out.extend_from_slice(&target.delivery.index.to_be_bytes());
            out.push(target.effective_qos.to_wire());
            out.push(target.cause as u8);
        }
        if wide {
            out.push(u8::from(self.live_retain.is_some()));
            if let Some(mask) = &self.live_retain {
                mask.encode_wide(self.targets.len(), out);
            }
        } else if let Some(mask) = &self.live_retain {
            let bits = mask.as_u16().unwrap_or(0);
            out.extend_from_slice(&bits.to_be_bytes());
        }
    }
    pub(crate) fn decode(
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
        tag: u8,
    ) -> Result<Self, RecipeError> {
        use crate::capacity::{ExchangeSlots, PayloadBytes, ReceiptSlots, References};
        let wide = tag == 22;
        let operation = r.operation()?;
        let will = r.operation()?;
        let now = MessageTime::decode(r)?;
        let publication =
            PublicationId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let route_revision = Revision::new(r.u64()?);
        let n = usize::from(r.u16()?);
        if n > max_topic.min(MAX_WILL_TOPIC_BYTES) {
            return Err(RecipeError::TopicTooLong(n));
        }
        let topic = SharedBytes::copy_from(r.take(n)?, max_topic)
            .map_err(|_| RecipeError::AllocationFailed)?;
        let payload = PayloadRef {
            id: PayloadId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?,
            length: PayloadBytes::new(r.u64()?),
        };
        let costs = Costs {
            payload_bytes: PayloadBytes::new(r.u64()?),
            references: References::new(r.u64()?),
            exchange_slots: ExchangeSlots::new(r.u64()?),
            receipt_slots: ReceiptSlots::new(r.u64()?),
        };
        let count = if wide {
            usize::from(r.u16()?)
        } else {
            usize::from(r.u8()?)
        };
        let ceiling = if wide {
            max_targets.min(MAX_RETAIN_MASK_TARGETS)
        } else {
            max_targets.min(LEGACY_MAX_TARGETS)
        };
        if wide && count <= LEGACY_MAX_TARGETS {
            return Err(RecipeError::InvalidField("noncanonical_wide_targets"));
        }
        if count > ceiling {
            return Err(RecipeError::TooManyTargets {
                count,
                max: ceiling,
            });
        }
        r.require_items(count, 22)?;
        let mut targets =
            BoundedVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        for _ in 0..count {
            let target = Target {
                session: SessionId::new(r.u64()?),
                session_revision: Revision::new(r.u64()?),
                delivery: DeliveryId {
                    publication,
                    index: r.u32()?,
                },
                effective_qos: r.qos()?,
                cause: match r.u8()? {
                    1 => DeliveryCause::LiveExact,
                    _ => return Err(RecipeError::InvalidField("will_cause")),
                },
            };
            targets
                .try_push(target)
                .map_err(|_| RecipeError::AllocationFailed)?;
        }
        let live_retain = if wide {
            if r.boolean("will_live_retain")? {
                Some(RetainMask::decode_wide(r, count, "will_live_retain")?)
            } else {
                None
            }
        } else if tag == 18 {
            Some(RetainMask::from_u16(r.u16()?))
        } else {
            None
        };
        Ok(Self {
            operation,
            will,
            now,
            publication,
            route_revision,
            topic,
            payload,
            costs,
            targets,
            live_retain,
        })
    }
}
