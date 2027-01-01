//! Message lifetime in the broker's time.
//!
//! An observation is frozen at receipt and copied unchanged into retained
//! replay. The broker's time goes on across its stops, so that a stored message
//! is always one of two things: fresh, or expired.

use crate::command::{
    FinishDelivery, Reader, Recipe, RecipeError, Sink, decode_whole, encode_delivery, encode_header,
};
use crate::ids::{DeliveryId, SessionId};
use crate::retained::{RetainedPublication, RetainedQos0};
use crate::wide::{KIND_WIDE_ADMIT, KIND_WIDE_RETAINED_QOS0, WideAdmit, WideRetainedQos0};

pub const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// An instant of the broker's time, supplied by the clock adapter: the same
/// nanoseconds as the deadlines of the sessions, never a reading of a clock of
/// the machine.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Default)]
pub struct MessageTime {
    pub logical: u64,
}

/// The original MQTT lifetime; every u32 value, including its maximum, is finite.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct MessageExpiry {
    pub observed: MessageTime,
    pub interval: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExpiryState {
    Fresh { remaining: u32 },
    Expired,
}

impl MessageExpiry {
    /// Expiry is exact at the deadline. Before it, the remaining wire seconds
    /// round up, equivalently subtracting only complete elapsed seconds.
    ///
    /// A message observed later than `now` has age zero: a stop whose length
    /// nothing tells can leave the broker's time behind its last messages.
    #[must_use]
    pub const fn state(self, now: MessageTime) -> ExpiryState {
        let elapsed = now.logical.saturating_sub(self.observed.logical);
        self.after_seconds(elapsed / NANOS_PER_SECOND)
    }

    /// Classify a complete-second age, including ages above the wire range.
    #[inline]
    #[must_use]
    pub const fn after_seconds(self, waited: u64) -> ExpiryState {
        if waited >= self.interval as u64 {
            return ExpiryState::Expired;
        }
        ExpiryState::Fresh {
            remaining: self.interval - waited as u32,
        }
    }

    /// The first instant at which `state` finds the message expired; none if
    /// the broker's time ends before.
    #[must_use]
    pub const fn expires_at(self) -> Option<u64> {
        if self.interval == 0 {
            return Some(0);
        }
        (self.observed.logical).checked_add(self.interval as u64 * NANOS_PER_SECOND)
    }

    /// A wake for checking expiry. At clock saturation or for a zero
    /// interval before observation, use `state` to decide expiry.
    #[must_use]
    pub const fn deadline(self) -> u64 {
        self.observed
            .logical
            .saturating_add(self.interval as u64 * NANOS_PER_SECOND)
    }

    pub fn encode(self, out: &mut impl Sink) {
        self.observed.encode(out);
        out.extend_from_slice(&self.interval.to_be_bytes());
    }

    pub fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        Ok(Self {
            observed: MessageTime::decode(reader)?,
            interval: reader.u32()?,
        })
    }
}

impl MessageTime {
    pub(crate) fn encode(self, out: &mut impl Sink) {
        out.extend_from_slice(&self.logical.to_be_bytes());
    }

    pub(crate) fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        Ok(Self {
            logical: reader.u64()?,
        })
    }
}

/// Legacy-shaped or wide admission within tag 13. QoS0 is retained and has no
/// exchange.
#[derive(PartialEq, Eq, Debug)]
pub enum ExpiringAdmission {
    Qos12(RetainedPublication),
    Qos0(RetainedQos0),
    WideQos12(WideAdmit),
    WideQos0(WideRetainedQos0),
}

#[derive(PartialEq, Eq, Debug)]
pub struct ExpiringPublication {
    pub admission: ExpiringAdmission,
    pub expiry: MessageExpiry,
}

/// Cancels a claimed copy only with a correlated certain-never-started frame.
/// The store guards the claim.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ExpireDelivery {
    pub finish: FinishDelivery,
    pub expiry: MessageExpiry,
    pub observed: MessageTime,
}

/// One absolute durable cancellation; the owner releases its matching cache.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ExpiredDelivery {
    pub delivery: DeliveryId,
    pub target: SessionId,
    /// Payload bytes this copy held for its target (the per-session queue
    /// bound releases them); 0 where the store does not report it.
    pub payload_len: u64,
    /// The QoS of the copy for its target: the per-session queue bound
    /// counts the QoS 1/2 copies only.
    pub qos: crate::packet::Qos,
}

impl ExpiringPublication {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        match &self.admission {
            ExpiringAdmission::Qos12(value) => {
                if value.admission.retain {
                    value.check_retained()
                } else {
                    value.admission.check_retained()?;
                    if value.admission.qos == crate::packet::Qos::AtMostOnce {
                        return Err(RecipeError::InvalidField("expiring_qos"));
                    }
                    if !value.retain_targets.is_zero() {
                        return Err(RecipeError::InvalidField("retain_targets"));
                    }
                    Ok(())
                }
            }
            ExpiringAdmission::Qos0(value) => value.check_retained(),
            ExpiringAdmission::WideQos12(value) => value.check(),
            ExpiringAdmission::WideQos0(value) => value.check(),
        }
    }

    pub(crate) fn encode(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        Self::encode_around(self.expiry, out, |out| {
            if let ExpiringAdmission::Qos12(value) = &self.admission
                && !value.admission.retain
            {
                return value.admission.encode_retained(out);
            }
            out.extend_from_slice(b"MQDR\0\x01");
            match &self.admission {
                ExpiringAdmission::Qos12(value) => value.encode_retained(out)?,
                ExpiringAdmission::Qos0(value) => value.encode_retained(out)?,
                ExpiringAdmission::WideQos12(value) => value.encode(out),
                ExpiringAdmission::WideQos0(value) => value.encode(out),
            }
            Ok(())
        })
    }

    /// Writes a recipe of the kind 13, from its kind on: the recipe that
    /// `inner` writes, then `expiry`.
    pub fn encode_around<S: Sink>(
        expiry: MessageExpiry,
        out: &mut S,
        inner: impl FnOnce(&mut S) -> Result<(), RecipeError>,
    ) -> Result<(), RecipeError> {
        out.push(13);
        encode_nested(out, inner)?;
        expiry.encode(out);
        Ok(())
    }

    /// The bytes of the recipe within a canonical kind-13 body (the bytes
    /// after the 7-byte recipe header), and the expiry that follows it.
    pub fn split_canonical_body(bytes: &[u8]) -> Result<(&[u8], MessageExpiry), RecipeError> {
        let mut reader = Reader { bytes };
        let nested = reader.nested(
            &[1, 10, 11, 20, 21, KIND_WIDE_ADMIT, KIND_WIDE_RETAINED_QOS0],
            "message_expiry_nested_kind",
        )?;
        let expiry = MessageExpiry::decode(&mut reader)?;
        reader.end()?;
        Ok((nested, expiry))
    }

    pub(crate) fn decode_canonical_body(
        last_kind: u8,
        bytes: &[u8],
        max_targets: usize,
        max_topic: usize,
    ) -> Result<Self, RecipeError> {
        let (nested, expiry) = Self::split_canonical_body(bytes)?;
        // No temporal extension can appear within a temporal wrapper. Existing
        // tag 10 retains its single legacy tag-1 envelope.
        let admission = match Recipe::decode_up_to(last_kind, nested, max_targets, max_topic)? {
            Recipe::AdmitPublication(admission) if !admission.retain => {
                ExpiringAdmission::Qos12(RetainedPublication {
                    admission,
                    retain_targets: crate::retained::RetainMask::EMPTY,
                })
            }
            Recipe::RetainedPublication(value) => ExpiringAdmission::Qos12(value),
            Recipe::RetainedQos0(value) => ExpiringAdmission::Qos0(value),
            Recipe::WideAdmit(value) => ExpiringAdmission::WideQos12(value),
            Recipe::WideRetainedQos0(value) => ExpiringAdmission::WideQos0(value),
            _ => return Err(RecipeError::InvalidField("message_expiry_nested_kind")),
        };
        let value = Self { admission, expiry };
        value.check()?;
        Ok(value)
    }
}

impl ExpireDelivery {
    pub(crate) fn check(&self) -> Result<(), RecipeError> {
        match self.expiry.state(self.observed) {
            ExpiryState::Expired => Ok(()),
            ExpiryState::Fresh { .. } => Err(RecipeError::InvalidField("message_still_fresh")),
        }
    }

    /// Writes the recipe from its kind on.
    pub fn encode(&self, out: &mut impl Sink) {
        out.push(16);
        let finish = self.finish;
        encode_delivery(
            out,
            finish.operation,
            finish.delivery,
            finish.target,
            finish.target_revision,
            finish.packet_id,
        );
        out.extend_from_slice(&finish.claim.to_be_bytes());
        self.expiry.encode(out);
        self.observed.encode(out);
    }

    /// Reads what follows the kind in what [`Self::encode`] writes; the check is
    /// yet to do.
    pub fn decode(reader: &mut Reader<'_>) -> Result<Self, RecipeError> {
        let (operation, delivery, target, target_revision, packet_id) = reader.delivery()?;
        Ok(Self {
            finish: FinishDelivery {
                operation,
                delivery,
                target,
                target_revision,
                packet_id,
                claim: reader.operation()?,
            },
            expiry: MessageExpiry::decode(reader)?,
            observed: MessageTime::decode(reader)?,
        })
    }

    /// Appends the canonical kind-16 recipe bytes (including the 7-byte header) to `out`.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        encode_header(out);
        self.encode(out);
        Ok(())
    }

    /// Decodes a canonical kind-16 body (the bytes after the 7-byte recipe header).
    pub fn decode_canonical_body(bytes: &[u8]) -> Result<Self, RecipeError> {
        decode_whole(bytes, Self::decode, Self::check)
    }
}

/// Appends the recipe `encode` appends, preceded by its length.
pub fn encode_nested<S: Sink>(
    out: &mut S,
    encode: impl FnOnce(&mut S) -> Result<(), RecipeError>,
) -> Result<(), RecipeError> {
    let at = out.position();
    out.extend_from_slice(&[0; 4]);
    encode(out)?;
    let len = u32::try_from(out.position() - at - 4)
        .map_err(|_| RecipeError::InvalidField("nested_length"))?;
    out.put_at(at, &len.to_be_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn at(logical: u64) -> MessageTime {
        MessageTime { logical }
    }

    const fn expiry(observed: u64, interval: u32) -> MessageExpiry {
        MessageExpiry {
            observed: at(observed),
            interval,
        }
    }

    #[test]
    fn exact_deadline_and_ceil_remaining_preserve_original_lifetime() {
        let expiry = expiry(100, 2);
        for (now, remaining) in [
            (100, 2),
            (101, 2),
            (1_000_000_099, 2),
            (1_000_000_100, 1),
            (2_000_000_099, 1),
        ] {
            assert_eq!(expiry.state(at(now)), ExpiryState::Fresh { remaining });
        }
        assert_eq!(expiry.deadline(), 2_000_000_100);
        assert_eq!(expiry.state(at(2_000_000_100)), ExpiryState::Expired);
        assert_eq!(expiry.state(at(u64::MAX)), ExpiryState::Expired);
    }

    #[test]
    fn a_message_observed_later_than_now_has_age_zero() {
        for observed in [100, u64::MAX] {
            assert_eq!(
                expiry(observed, 2).state(at(0)),
                ExpiryState::Fresh { remaining: 2 }
            );
            assert_eq!(expiry(observed, 0).state(at(0)), ExpiryState::Expired);
        }
    }

    #[test]
    fn a_message_expires_at_the_first_instant_that_finds_it_expired() {
        let expired = |expiry: MessageExpiry, now| expiry.state(at(now)) == ExpiryState::Expired;
        for observed in [0, 1, 100, u64::MAX - 2_000_000_001, u64::MAX - 1, u64::MAX] {
            for interval in [0, 1, 2, u32::MAX] {
                let expiry = expiry(observed, interval);
                let Some(first) = expiry.expires_at() else {
                    assert!(!expired(expiry, u64::MAX));
                    continue;
                };
                assert!(expired(expiry, first) && expired(expiry, u64::MAX));
                assert!(first == 0 || !expired(expiry, first - 1));
            }
        }
    }

    #[test]
    fn zero_and_maximum_intervals_are_finite() {
        assert_eq!(expiry(0, 0).state(at(0)), ExpiryState::Expired);
        let largest = expiry(0, u32::MAX);
        assert_eq!(
            largest.state(at(0)),
            ExpiryState::Fresh {
                remaining: u32::MAX
            }
        );
        let end = largest.deadline();
        assert_eq!(
            largest.state(at(end - 1)),
            ExpiryState::Fresh { remaining: 1 }
        );
        assert_eq!(largest.state(at(end)), ExpiryState::Expired);
    }
}
