//! Bounded retained values and transactional subscription replay (ADR 0032).
use crate::capacity::BoundedVec;
use crate::command::{
    AdmitPublication, Costs, PayloadRef, Reader, Recipe, RecipeError, Sink, Target, decode_whole,
    encode_header, encode_payload, encode_text,
};
use crate::ids::{
    ConnectionGeneration, OperationId, PublicationId, RequestId, Revision, SessionId,
};
use crate::packet::SharedBytes;
use alloc::sync::Arc;
use alloc::vec::Vec;

/// Maximum destinations represented in a per-target RETAIN bitset (ADR 0051).
pub const MAX_RETAIN_MASK_TARGETS: usize = 1_024;
/// Historical target count threshold for legacy 16-bit RETAIN masks.
pub const LEGACY_MAX_TARGETS: usize = 16;

/// Compact canonical per-target RETAIN bitset (RAP).
///
/// Up to 64 targets stay inline with no heap allocation; higher target indices
/// spill into a trimmed byte slice so equality depends solely on the set of
/// marked indices.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum RetainMask {
    Inline(u64),
    Wide(Arc<[u8]>),
}

impl Default for RetainMask {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl From<u16> for RetainMask {
    fn from(mask: u16) -> Self {
        Self::from_u16(mask)
    }
}

// The caller has established a nonempty slice and a nonzero last byte.
fn wide_fits(len: usize, last: u8, targets: usize) -> bool {
    if len > targets.div_ceil(8) {
        return false;
    }
    let highest = (len - 1) * 8 + (7 - last.leading_zeros() as usize);
    highest < targets
}

#[test]
fn wide_bit_index_must_not_wrap() {
    assert!(wide_fits(128, 128, 1024));
    assert!(!wide_fits(128, 128, 1023));
    // 2^29 + 1 bytes on i686. Exercise the length without allocating them.
    assert!(!wide_fits(usize::MAX / 8 + 2, 1, 65));
}

impl RetainMask {
    pub const EMPTY: Self = Self::Inline(0);

    #[must_use]
    pub const fn from_u16(mask: u16) -> Self {
        Self::Inline(mask as u64)
    }

    #[must_use]
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let mut end = bytes.len();
        while end > 0 && bytes[end - 1] == 0 {
            end -= 1;
        }
        if end <= 8 {
            let mut raw = [0u8; 8];
            raw[..end].copy_from_slice(&bytes[..end]);
            Self::Inline(u64::from_le_bytes(raw))
        } else {
            Self::Wide(Arc::from(&bytes[..end]))
        }
    }

    pub fn from_predicate(
        len: usize,
        mut pred: impl FnMut(usize) -> bool,
    ) -> Result<Self, RecipeError> {
        if len > MAX_RETAIN_MASK_TARGETS {
            return Err(RecipeError::InvalidField("retain_targets"));
        }
        let mut inline = 0u64;
        let mut wide: Option<Vec<u8>> = None;
        for index in 0..len {
            if !pred(index) {
                continue;
            }
            if index < 64 && wide.is_none() {
                inline |= 1u64 << index;
            } else {
                let buf = wide.get_or_insert_with(|| {
                    let mut v = Vec::new();
                    v.extend_from_slice(&inline.to_le_bytes());
                    v
                });
                let byte_idx = index / 8;
                if buf.len() <= byte_idx {
                    buf.resize(byte_idx + 1, 0);
                }
                buf[byte_idx] |= 1u8 << (index % 8);
            }
        }
        Ok(match wide {
            None => Self::Inline(inline),
            Some(buf) => Self::from_bytes(&buf),
        })
    }

    #[must_use]
    pub fn is_zero(&self) -> bool {
        matches!(self, Self::Inline(0))
    }

    #[must_use]
    pub fn is_set(&self, index: usize) -> bool {
        match self {
            Self::Inline(bits) => index < 64 && (*bits & (1u64 << index)) != 0,
            Self::Wide(bytes) => bytes
                .get(index / 8)
                .is_some_and(|byte| (*byte & (1u8 << (index % 8))) != 0),
        }
    }

    #[must_use]
    pub fn as_u16(&self) -> Option<u16> {
        match self {
            Self::Inline(bits) => u16::try_from(*bits).ok(),
            Self::Wide(_) => None,
        }
    }

    pub fn check(&self, target_count: usize, field: &'static str) -> Result<(), RecipeError> {
        if target_count > MAX_RETAIN_MASK_TARGETS {
            return Err(RecipeError::InvalidField(field));
        }
        match self {
            Self::Inline(bits) => {
                if target_count == 0 {
                    if *bits != 0 {
                        return Err(RecipeError::InvalidField(field));
                    }
                } else if target_count < 64 && (*bits >> target_count) != 0 {
                    return Err(RecipeError::InvalidField(field));
                }
            }
            Self::Wide(bytes) => {
                if bytes.len() <= 8 {
                    return Err(RecipeError::InvalidField(field));
                }
                let last = bytes[bytes.len() - 1];
                if last == 0 {
                    return Err(RecipeError::InvalidField(field));
                }
                if !wide_fits(bytes.len(), last, target_count) {
                    return Err(RecipeError::InvalidField(field));
                }
            }
        }
        Ok(())
    }

    pub fn encode_wide(&self, target_count: usize, out: &mut impl Sink) {
        let byte_len = target_count.div_ceil(8);
        out.extend_from_slice(&(byte_len as u16).to_be_bytes());
        match self {
            Self::Inline(bits) => {
                let raw = bits.to_le_bytes();
                let copy = byte_len.min(8);
                out.extend_from_slice(&raw[..copy]);
                if byte_len > copy {
                    (copy..byte_len).for_each(|_| out.push(0));
                }
            }
            Self::Wide(bytes) => {
                let copy = byte_len.min(bytes.len());
                out.extend_from_slice(&bytes[..copy]);
                if byte_len > copy {
                    (copy..byte_len).for_each(|_| out.push(0));
                }
            }
        }
    }

    pub fn decode_wide(
        r: &mut crate::command::Reader<'_>,
        target_count: usize,
        field: &'static str,
    ) -> Result<Self, RecipeError> {
        let expected = target_count.div_ceil(8);
        let len = usize::from(r.u16()?);
        if len != expected {
            return Err(RecipeError::InvalidField(field));
        }
        let slice = r.take(len)?;
        let rem = target_count % 8;
        if rem != 0 && slice.last().is_some_and(|last| (*last >> rem) != 0) {
            return Err(RecipeError::InvalidField(field));
        }
        Ok(Self::from_bytes(slice))
    }
}

/// Tag 10 (up to 16 targets, legacy bytes) or tag 20 (17..=1024 targets).
#[derive(PartialEq, Eq, Debug)]
pub struct RetainedPublication {
    pub admission: AdmitPublication,
    /// Bit i preserves the publication RETAIN flag for live target i (RAP).
    pub retain_targets: RetainMask,
}

/// QoS0 has an occurrence, not an invented MQTT Packet Identifier/exchange.
/// Tag 11 (up to 16 targets, legacy bytes) or tag 21 (17..=1024 targets).
#[derive(Debug)]
pub struct RetainedQos0 {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub connection: ConnectionGeneration,
    pub ingress_order: u64,
    pub route_revision: Revision,
    pub topic: SharedBytes,
    pub payload: PayloadRef,
    pub costs: Costs,
    pub targets: BoundedVec<Target>,
    pub retain_targets: RetainMask,
}

impl RetainedPublication {
    /// Appends the canonical kind-10 or kind-20 recipe bytes (including the
    /// 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check_retained()?;
        encode_header(out);
        self.encode_retained(out)
    }

    /// Decodes a canonical body (the bytes after the 7-byte recipe header) of
    /// the `kind` 10 or 20.
    pub fn decode_canonical_body(
        kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let decode = |r: &mut Reader<'_>| Self::decode(kind, r, max_targets, max_topic);
        decode_whole(bytes, decode, Self::check_retained)
    }

    fn decode(
        kind: u8,
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        // Reject nested extensions before decoding: depth is exactly one.
        let nested = r.nested(&[1], "retained_nested_kind")?;
        let (_, body) = Recipe::check_header(1, nested)?;
        let admission = AdmitPublication::decode_canonical_body(body, max_targets, max_topic)?;
        let count = admission.targets.len();
        let retain_targets = if kind == 20 {
            if count <= LEGACY_MAX_TARGETS {
                return Err(RecipeError::InvalidField("noncanonical_wide_targets"));
            }
            RetainMask::decode_wide(r, count, "retain_targets")?
        } else {
            if count > LEGACY_MAX_TARGETS {
                return Err(RecipeError::InvalidField("retain_targets"));
            }
            RetainMask::from_u16(r.u16()?)
        };
        Ok(Self {
            admission,
            retain_targets,
        })
    }
}

/// What a retained publication at QoS 0 has before its topic (kinds 11, 21 and 27).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RetainedQos0Head {
    pub operation: OperationId,
    pub request: RequestId,
    pub publication: PublicationId,
    pub session: SessionId,
    pub session_revision: Revision,
    pub connection: ConnectionGeneration,
    pub ingress_order: u64,
    pub route_revision: Revision,
}

impl RetainedQos0Head {
    pub fn encode(&self, out: &mut impl Sink) {
        out.extend_from_slice(&self.operation.to_be_bytes());
        out.extend_from_slice(&self.request.to_be_bytes());
        out.extend_from_slice(&self.publication.to_be_bytes());
        out.extend_from_slice(&self.session.to_be_bytes());
        out.extend_from_slice(&self.session_revision.to_be_bytes());
        out.extend_from_slice(&self.connection.to_be_bytes());
        out.extend_from_slice(&self.ingress_order.to_be_bytes());
        out.extend_from_slice(&self.route_revision.to_be_bytes());
    }

    pub fn decode(r: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let operation = r.operation()?;
        let request = RequestId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let publication =
            PublicationId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)?;
        let session = SessionId::new(r.u64()?);
        let session_revision = Revision::new(r.u64()?);
        let connection = ConnectionGeneration::new(r.u64()?);
        let ingress_order = r.u64()?;
        let route_revision = Revision::new(r.u64()?);
        Ok(Self {
            operation,
            request,
            publication,
            session,
            session_revision,
            connection,
            ingress_order,
            route_revision,
        })
    }
}

impl RetainedQos0 {
    /// Appends the canonical kind-11 or kind-21 recipe bytes (including the
    /// 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check_retained()?;
        encode_header(out);
        self.encode_retained(out)
    }

    /// Decodes a canonical body (the bytes after the 7-byte recipe header) of
    /// the `kind` 11 or 21.
    pub fn decode_canonical_body(
        kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let decode = |r: &mut Reader<'_>| Self::decode(kind, r, max_targets, max_topic);
        decode_whole(bytes, decode, Self::check_retained)
    }

    fn decode(
        kind: u8,
        r: &mut Reader<'_>,
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let wide = kind == 21;
        let head = RetainedQos0Head::decode(r)?;
        let topic = r.text(max_topic)?;
        let (payload, costs) = r.payload()?;
        let count = if wide {
            usize::from(r.u16()?)
        } else {
            usize::from(r.u8()?)
        };
        if wide && count <= LEGACY_MAX_TARGETS {
            return Err(RecipeError::InvalidField("noncanonical_wide_targets"));
        }
        if !wide && count > LEGACY_MAX_TARGETS {
            return Err(RecipeError::InvalidField("retain_targets"));
        }
        if count > max_targets {
            return Err(RecipeError::TooManyTargets {
                count,
                max: max_targets,
            });
        }
        if count > MAX_RETAIN_MASK_TARGETS {
            return Err(RecipeError::InvalidField("retain_targets"));
        }
        r.require_items(count, 22)?;
        let mut targets =
            BoundedVec::with_capacity(count).map_err(|_| RecipeError::AllocationFailed)?;
        r.each(
            count,
            |r| r.target(head.publication, "cause"),
            |target| targets.try_push(target).is_ok(),
        )?;
        let retain_targets = if wide {
            RetainMask::decode_wide(r, count, "retain_targets")?
        } else {
            RetainMask::from_u16(r.u16()?)
        };
        Ok(Self {
            operation: head.operation,
            request: head.request,
            publication: head.publication,
            session: head.session,
            session_revision: head.session_revision,
            connection: head.connection,
            ingress_order: head.ingress_order,
            route_revision: head.route_revision,
            topic,
            payload,
            costs,
            targets,
            retain_targets,
        })
    }
}

impl PartialEq for RetainedQos0 {
    fn eq(&self, other: &Self) -> bool {
        self.operation == other.operation
            && self.request == other.request
            && self.publication == other.publication
            && self.session == other.session
            && self.session_revision == other.session_revision
            && self.connection == other.connection
            && self.ingress_order == other.ingress_order
            && self.route_revision == other.route_revision
            && self.topic == other.topic
            && self.payload == other.payload
            && self.costs == other.costs
            && self.targets.as_slice() == other.targets.as_slice()
            && self.retain_targets == other.retain_targets
    }
}
impl Eq for RetainedQos0 {}

impl RetainedPublication {
    pub(crate) fn check_retained(&self) -> Result<(), RecipeError> {
        // Check the legacy-shaped payload without changing its encoding.
        self.admission.check_retained()?;
        if self.admission.qos == crate::packet::Qos::AtMostOnce {
            return Err(RecipeError::InvalidField("retained_qos"));
        }
        if !self.admission.retain {
            return Err(RecipeError::InvalidField("retained_flag"));
        }
        self.retain_targets
            .check(self.admission.targets.len(), "retain_targets")
    }
}

impl RetainedQos0 {
    pub(crate) fn check_retained(&self) -> Result<(), RecipeError> {
        if self
            .targets
            .as_slice()
            .iter()
            .any(|target| target.cause != crate::command::DeliveryCause::LiveExact)
        {
            return Err(RecipeError::InvalidField("admission_cause"));
        }
        if !crate::topic::valid_name(self.topic.as_slice()) || self.ingress_order == 0 {
            return Err(RecipeError::InvalidField("retained_qos0_source"));
        }
        if self
            .targets
            .as_slice()
            .iter()
            .any(|t| t.delivery.publication != self.publication)
        {
            return Err(RecipeError::ForeignDelivery);
        }
        self.retain_targets
            .check(self.targets.len(), "retain_targets")
    }
}

/// Checks that `count` consecutive identities, the first of them `first`,
/// exist and are of the producer of `operation`.
pub(crate) fn check_identity_range(
    operation: OperationId,
    first: PublicationId,
    count: u64,
) -> Result<(), RecipeError> {
    if first.sequence().get() == 0
        || first.incarnation() != operation.incarnation()
        || first.epoch() != operation.epoch()
        || first.owner() != operation.owner()
        || first.sequence().get().checked_add(count - 1).is_none()
    {
        return Err(RecipeError::InvalidField("replay_identity_range"));
    }
    Ok(())
}

impl RetainedPublication {
    pub(crate) fn encode_retained(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        let wide = self.admission.targets.len() > LEGACY_MAX_TARGETS;
        out.push(if wide { 20 } else { 10 });
        crate::message_expiry::encode_nested(out, |out| self.admission.encode_retained(out))?;
        if wide {
            self.retain_targets
                .encode_wide(self.admission.targets.len(), out);
        } else {
            let mask = self
                .retain_targets
                .as_u16()
                .ok_or(RecipeError::InvalidField("retain_targets"))?;
            out.extend_from_slice(&mask.to_be_bytes());
        }

        Ok(())
    }
}

impl RetainedQos0 {
    pub(crate) fn encode_retained(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        let wide = self.targets.len() > LEGACY_MAX_TARGETS;
        out.push(if wide { 21 } else { 11 });
        let head = RetainedQos0Head {
            operation: self.operation,
            request: self.request,
            publication: self.publication,
            session: self.session,
            session_revision: self.session_revision,
            connection: self.connection,
            ingress_order: self.ingress_order,
            route_revision: self.route_revision,
        };
        head.encode(out);
        encode_text(&self.topic, out);
        encode_payload(&self.payload, &self.costs, out);
        if wide {
            out.extend_from_slice(&(self.targets.len() as u16).to_be_bytes());
        } else {
            out.push(self.targets.len() as u8);
        }
        for target in self.targets.as_slice() {
            target.encode(out);
        }
        if wide {
            self.retain_targets.encode_wide(self.targets.len(), out);
        } else {
            let mask = self
                .retain_targets
                .as_u16()
                .ok_or(RecipeError::InvalidField("retain_targets"))?;
            out.extend_from_slice(&mask.to_be_bytes());
        }

        Ok(())
    }
}
