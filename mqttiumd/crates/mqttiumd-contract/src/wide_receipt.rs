//! What a store keeps of the command of a wide publication.
//!
//! Its targets can take 17 million bytes, and the store has them in the
//! deliveries they became. The receipt holds everything else, how many there
//! were and a digest of them: enough to tell the same command, asked for
//! again, from another one with the same operation. All integers are
//! big-endian.
//!
//! ```text
//! "MQDD" format:u16 (1) wrappers:u8
//! with wrappers & 1, of kind 23:   properties_len:u32 properties
//! with wrappers & 2, of kind 13:   received:8 interval_seconds:u32
//! the recipe of kind 26, 27 or 28, from its kind to its costs
//! target_count:u32
//! the SHA-256 of "mqttiumd-wide-targets-v1\0" kind:u8 target_count:u32 targets
//!   with wrappers & 4, of kind 31: and the identifiers of the targets
//! ```

use alloc::vec::Vec;

use crate::command::{FrozenRecipe, Reader, Recipe, RecipeError};
use crate::ids::{
    ExchangeGeneration, ExchangeId, OperationId, PayloadId, PublicationId, SessionId,
};
use crate::message_expiry::MessageExpiry;
use crate::packet::Qos;
use crate::properties::{MAX_CANONICAL_PROPERTY_BYTES, PublishProperties};
use crate::wide::{
    KIND_WIDE_ADMIT, KIND_WIDE_RETAINED_QOS0, KIND_WIDE_WILL, Wide, check_count, check_payload,
    decode_payload,
};

const MAGIC: &[u8; 4] = b"MQDD";
const FORMAT: u16 = 1;
const ANNOTATED: u8 = 1;
const EXPIRING: u8 = 2;
const IDENTIFIED: u8 = 4;
const DIGEST_DOMAIN: &[u8] = b"mqttiumd-wide-targets-v1\0";

/// A receipt read back: what it says of the identities its command used.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WideReceipt {
    pub operation: OperationId,
    pub publication: PublicationId,
    pub payload: PayloadId,
    pub source: WideSource,
}

/// Where a wide publication came from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WideSource {
    /// A client, at QoS 1 or 2.
    Exchange(ExchangeId),
    /// A client, at QoS 0.
    RetainedQos0,
    Will(OperationId),
}

impl Recipe {
    /// The receipt of a wide publication, and None for any other recipe.
    /// `sha256` hashes the parts one after the other.
    pub fn wide_receipt(
        &self,
        sha256: impl FnOnce(&[&[u8]]) -> [u8; 32],
    ) -> Result<Option<Vec<u8>>, RecipeError> {
        let Some(wide) = self.wide() else {
            return Ok(None);
        };
        let (properties, expiry) = (self.properties(), self.expiry());
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&FORMAT.to_be_bytes());
        let annotated = if properties.is_some() { ANNOTATED } else { 0 };
        let expiring = if expiry.is_some() { EXPIRING } else { 0 };
        let mut identifiers = Vec::new();
        let identified = self.identifiers().map_or(0, |ids| {
            ids.encode(&mut identifiers);
            IDENTIFIED
        });
        out.push(annotated | expiring | identified);
        if let Some(properties) = properties {
            crate::message_expiry::encode_nested(&mut out, |out| properties.encode_canonical(out))?;
        }
        if let Some(expiry) = expiry {
            expiry.encode(&mut out);
        }
        let kind = out.len();
        wide.encode_head(&mut out);
        let targets = &wide.message().targets;
        let count = (targets.len() as u32).to_be_bytes();
        let digest = sha256(&[
            DIGEST_DOMAIN,
            &[out[kind]],
            &count,
            targets.as_bytes(),
            &identifiers,
        ]);
        out.extend_from_slice(&count);
        out.extend_from_slice(&digest);
        Ok(Some(out))
    }
}

impl FrozenRecipe {
    /// What a store keeps of this command beside its decision, and compares
    /// the same operation asked for again with: the receipt of a wide
    /// publication, the canonical bytes of any other recipe.
    pub fn receipt(&self, sha256: impl FnOnce(&[&[u8]]) -> [u8; 32]) -> Vec<u8> {
        // A frozen recipe was checked: none fails to encode.
        match self.get().wide_receipt(sha256) {
            Ok(Some(receipt)) => receipt,
            Ok(None) | Err(_) => self.to_canonical_bytes(),
        }
    }
}

impl WideReceipt {
    /// Whether `receipt` is that of a wide publication: the others begin with
    /// the recipe of their command.
    #[must_use]
    pub fn begins(receipt: &[u8]) -> bool {
        receipt.starts_with(MAGIC)
    }

    /// Reads a receipt whose topic takes at most `max_topic` bytes, refusing
    /// what no publication gives. The digest is not checked: the targets it is
    /// of are not there.
    pub fn decode(bytes: &[u8], max_topic: usize) -> Result<Self, RecipeError> {
        let mut r = Reader { bytes };
        if r.take(4)? != MAGIC {
            return Err(RecipeError::BadMagic);
        }
        let format = r.u16()?;
        if format != FORMAT {
            return Err(RecipeError::UnknownFormat(format));
        }
        let wrappers = r.u8()?;
        if wrappers & !(ANNOTATED | EXPIRING | IDENTIFIED) != 0 {
            return Err(RecipeError::InvalidField("wide_receipt_wrappers"));
        }
        if wrappers & ANNOTATED != 0 {
            let len = r.u32()? as usize;
            if len == 0 || len > MAX_CANONICAL_PROPERTY_BYTES {
                return Err(RecipeError::InvalidField("publish_properties_size"));
            }
            PublishProperties::decode_canonical(r.take(len)?)?;
        }
        if wrappers & EXPIRING != 0 {
            MessageExpiry::decode(&mut r)?;
        }
        let kind = r.u8()?;
        let operation = r.operation()?;
        let id = |r: &mut Reader<'_>| {
            PublicationId::from_be_slice(r.take(32)?).map_err(|_| RecipeError::Truncated)
        };
        let (publication, source, retain, exchanges) = match kind {
            KIND_WIDE_ADMIT => {
                let _request = r.take(32)?;
                let publication = id(&mut r)?;
                let session = SessionId::new(r.u64()?);
                let _session_revision = r.u64()?;
                r.packet_id()?;
                let source = WideSource::Exchange(ExchangeId {
                    session,
                    generation: ExchangeGeneration::new(r.u64()?),
                });
                let _route_revision = r.u64()?;
                let exchanges = match r.qos()? {
                    Qos::AtMostOnce => return Err(RecipeError::InvalidField("wide_admit_qos")),
                    Qos::AtLeastOnce => 0,
                    Qos::ExactlyOnce => 1,
                };
                (publication, source, r.boolean("retain")?, exchanges)
            }
            KIND_WIDE_RETAINED_QOS0 => {
                let _request = r.take(32)?;
                let publication = id(&mut r)?;
                let _session_revision_and_connection = r.take(24)?;
                if r.u64()? == 0 {
                    return Err(RecipeError::InvalidField("ingress_order"));
                }
                let _route_revision = r.u64()?;
                (publication, WideSource::RetainedQos0, true, 0)
            }
            KIND_WIDE_WILL if wrappers & !IDENTIFIED == 0 => {
                let source = WideSource::Will(r.operation()?);
                let _now = r.u64()?;
                let publication = id(&mut r)?;
                let _route_revision = r.u64()?;
                (publication, source, r.boolean("retain")?, 0)
            }
            kind => return Err(RecipeError::UnknownKind(kind)),
        };
        let topic_len = usize::from(r.u16()?);
        if topic_len > max_topic {
            return Err(RecipeError::TopicTooLong(topic_len));
        }
        if !crate::topic::valid_name(r.take(topic_len)?) {
            return Err(RecipeError::InvalidField("topic_name"));
        }
        let (payload, costs) = decode_payload(&mut r)?;
        let count = r.u32()? as usize;
        check_count(count, usize::MAX)?;
        check_payload(payload, &costs, count, retain, exchanges)?;
        let _digest = r.take(32)?;
        if !r.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            operation,
            publication,
            payload: payload.id,
            source,
        })
    }
}

impl Wide<'_> {
    fn encode_head(self, out: &mut Vec<u8>) {
        match self {
            Self::Admit(value) => value.encode_head(out),
            Self::RetainedQos0(value) => value.encode_head(out),
            Self::Will(value) => value.encode_head(out),
        }
    }
}
