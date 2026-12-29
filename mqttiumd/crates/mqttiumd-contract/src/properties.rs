//! Bounded MQTT 5 PUBLISH application properties (ADR 0053).
//!
//! Carries the five end-to-end application properties of MQTT 5.0 PUBLISH
//! packets: Payload Format Indicator (`0x01`), Content Type (`0x03`),
//! Response Topic (`0x08`), Correlation Data (`0x09`), and ordered User
//! Properties (`0x26`). Message Expiry Interval (`0x02`) remains owned by
//! [`crate::message_expiry::MessageExpiry`] because its remaining wire value
//! ages with the monotonic clock.
//!
//! This module lives in `mqttiumd-contract` (`no_std + alloc`, no unsafe) so
//! the core, every store backend, and the wire codec share one canonical
//! representation and exact size accounting.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::borrow::Borrow;

use crate::command::{Reader, RecipeError, Sink};
use crate::ids::SessionId;
use crate::packet::SharedBytes;
use crate::subscription_id::{GroupCopy, ReceiverIds, SubscriptionIds};

/// The most bytes these properties take in a PUBLISH: those of the longest
/// packet a broker receives, which is their only bound, and that of the number
/// of User Properties.
pub const MAX_PROPERTY_BYTES: usize = 1_115_136;

/// The most bytes the canonical form of these properties takes: the flags and
/// the length of the User Properties beside those of the packet.
pub const MAX_CANONICAL_PROPERTY_BYTES: usize = MAX_PROPERTY_BYTES + 5;

const FLAG_PAYLOAD_FORMAT: u8 = 0x01;
const FLAG_CONTENT_TYPE: u8 = 0x02;
const FLAG_RESPONSE_TOPIC: u8 = 0x04;
const FLAG_CORRELATION_DATA: u8 = 0x08;
const FLAG_USER_PROPERTIES: u8 = 0x10;
const ALL_FLAGS: u8 = FLAG_PAYLOAD_FORMAT
    | FLAG_CONTENT_TYPE
    | FLAG_RESPONSE_TOPIC
    | FLAG_CORRELATION_DATA
    | FLAG_USER_PROPERTIES;

/// The identifier of a User Property in a packet.
const USER_PROPERTY: u8 = 0x26;

/// Exact MQTT Variable Byte Integer length (1..=4 bytes).
#[must_use]
pub const fn varint_len(value: usize) -> usize {
    if value < 128 {
        1
    } else if value < 16_384 {
        2
    } else if value < 2_097_152 {
        3
    } else {
        4
    }
}

/// Validates an MQTT 5 UTF-8 Encoded String (section 1.5.4): well-formed
/// UTF-8, length <= 65,535, no U+0000, no disallowed control characters
/// (`U+0001..=U+001F`, `U+007F..=U+009F`), and no Unicode noncharacters.
#[must_use]
pub fn valid_mqtt_utf8(bytes: &[u8]) -> bool {
    if bytes.len() > usize::from(u16::MAX) {
        return false;
    }
    let Ok(text) = core::str::from_utf8(bytes) else {
        return false;
    };
    !text.chars().any(|c| {
        let n = u32::from(c);
        n <= 0x1f
            || (0x7f..=0x9f).contains(&n)
            || (0xfdd0..=0xfdef).contains(&n)
            || n & 0xfffe == 0xfffe
    })
}

/// Validates an MQTT 5 Response Topic (section 3.3.2.3.5): valid non-empty
/// MQTT UTF-8 string containing no wildcard characters (`+`, `#`).
#[must_use]
pub fn valid_response_topic(bytes: &[u8]) -> bool {
    !bytes.is_empty() && valid_mqtt_utf8(bytes) && !bytes.iter().any(|b| matches!(*b, b'+' | b'#'))
}

/// The properties of the copies of a message: those of the message, which all
/// have, and the Subscription Identifiers of each.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct CopyProperties {
    pub message: Option<Arc<PublishProperties>>,
    /// Those of the copy that a receiver gets for its own subscriptions.
    pub identifiers: Option<ReceiverIds<SessionId>>,
    /// The most bytes that the identifier of a copy for a group takes in it. Each
    /// says its own ([`GroupCopy`]).
    pub of_groups: usize,
}

impl CopyProperties {
    /// Those of the copy of `receiver` for its own subscriptions.
    #[must_use]
    pub fn of(&self, receiver: SessionId) -> Option<Arc<PublishProperties>> {
        self.of_copy(receiver, None)
    }

    /// Those of the copy of `receiver` for its own subscriptions, or for `group`.
    #[must_use]
    pub fn of_copy(
        &self,
        receiver: SessionId,
        group: Option<GroupCopy>,
    ) -> Option<Arc<PublishProperties>> {
        PublishProperties::of_copy(self.message.clone(), self.identifiers_of(receiver, group))
    }

    /// The identifiers alone of that copy.
    #[must_use]
    pub fn identifiers_of(
        &self,
        receiver: SessionId,
        group: Option<GroupCopy>,
    ) -> Option<SubscriptionIds> {
        match group {
            Some(group) => group.identifier().map(SubscriptionIds::one),
            None => self.identifiers.as_ref().and_then(|ids| ids.of(receiver)),
        }
    }

    /// Their bytes in the packet (`PublishProperties::wire_len`).
    #[must_use]
    pub fn wire_len_of(&self, receiver: SessionId, group: Option<GroupCopy>) -> usize {
        let ids = match group {
            Some(group) => group.wire_len(),
            None => self
                .identifiers
                .as_ref()
                .map_or(0, |ids| ids.len_of(receiver)),
        };
        self.message_len().saturating_add(ids)
    }

    /// What those of any copy count, no less than their bytes in the packet.
    #[must_use]
    pub fn most(&self) -> usize {
        let ids = self.identifiers.as_ref();
        self.message_len()
            .saturating_add(ids.map_or(0, ReceiverIds::most_of_one).max(self.of_groups))
    }

    fn message_len(&self) -> usize {
        let message = self.message.as_deref();
        message.map_or(0, PublishProperties::wire_len)
    }
}

/// The User Properties of a message, in the order and as many times as they
/// were given: one block, encoded as in the packet. The block is always made
/// of whole pairs, whose text [`PublishProperties::check`] validates.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct UserProperties(Arc<[u8]>);

/// Takes the first pair of a block, or nothing where the block has no whole
/// pair first.
fn take_pair<'a>(block: &mut &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    fn text(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
        let (length, bytes) = bytes.split_first_chunk::<2>()?;
        bytes.split_at_checked(usize::from(u16::from_be_bytes(*length)))
    }
    let (name, rest) = text(block.strip_prefix(&[USER_PROPERTY])?)?;
    let (value, rest) = text(rest)?;
    *block = rest;
    Some((name, value))
}

impl UserProperties {
    /// Copies the pairs of `block`, encoded as in the packet.
    pub fn from_block(block: &[u8]) -> Result<Self, RecipeError> {
        let mut rest = block;
        while take_pair(&mut rest).is_some() {}
        if !rest.is_empty() {
            return Err(RecipeError::InvalidField("user_properties"));
        }
        Ok(Self(Arc::from(block)))
    }

    /// Encodes `pairs`, each name and each value of at most 65,535 bytes.
    pub fn from_pairs<N: Borrow<[u8]>, V: Borrow<[u8]>>(
        pairs: impl IntoIterator<Item = (N, V)>,
    ) -> Result<Self, RecipeError> {
        let mut block = Vec::new();
        for (name, value) in pairs {
            block.push(USER_PROPERTY);
            for text in [name.borrow(), value.borrow()] {
                let length = u16::try_from(text.len())
                    .map_err(|_| RecipeError::InvalidField("user_property"))?;
                block.extend_from_slice(&length.to_be_bytes());
                block.extend_from_slice(text);
            }
        }
        Ok(Self(Arc::from(block)))
    }

    /// The pairs encoded as in the packet.
    #[must_use]
    pub fn as_block(&self) -> &[u8] {
        &self.0
    }

    /// The names and the values, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut rest = self.as_block();
        core::iter::from_fn(move || take_pair(&mut rest))
    }

    /// How many pairs there are: it reads them all.
    #[must_use]
    pub fn len(&self) -> usize {
        self.iter().count()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Immutable MQTT 5 PUBLISH application properties forwarded end-to-end.
///
/// All User Properties are forwarded unaltered (MQTT-3.3.2-17) and their order
/// is preserved verbatim (MQTT-3.3.2-18).
///
/// The copy of one receiver has its Subscription Identifiers beside them.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct PublishProperties {
    pub payload_format_indicator: Option<u8>,
    pub content_type: Option<SharedBytes>,
    pub response_topic: Option<SharedBytes>,
    pub correlation_data: Option<SharedBytes>,
    pub user_properties: UserProperties,
    /// None in a message that is received or stored, for all its receivers.
    pub subscription_ids: Option<SubscriptionIds>,
}

// Unvalidated fields may count one shared allocation more than once.
fn property_bytes(base: usize, a: usize, b: usize, c: usize, users: usize) -> usize {
    // Each individual slice and its short prefix fit (isize::MAX + 4).
    base.saturating_add(a)
        .saturating_add(b)
        .saturating_add(c)
        .saturating_add(users)
}

impl PublishProperties {
    /// Those of the copy of a receiver that gets `ids`, of a message with `shared`:
    /// `shared` itself without any.
    #[must_use]
    pub fn of_copy(shared: Option<Arc<Self>>, ids: Option<SubscriptionIds>) -> Option<Arc<Self>> {
        if ids.is_none() {
            return shared;
        }
        Some(Arc::new(Self {
            subscription_ids: ids,
            ..shared.map_or_else(Self::default, Arc::unwrap_or_clone)
        }))
    }

    /// Whether no property is present.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.payload_format_indicator.is_none()
            && self.content_type.is_none()
            && self.response_topic.is_none()
            && self.correlation_data.is_none()
            && self.user_properties.is_empty()
            && self.subscription_ids.is_none()
    }

    /// Exact MQTT 5 wire length of validated properties inside the PUBLISH
    /// Properties section (excluding the Property Length varint and excluding
    /// Message Expiry Interval `0x02`).
    #[must_use]
    pub fn wire_len(&self) -> usize {
        let ids = self.subscription_ids.as_ref();
        self.application_len()
            .saturating_add(ids.map_or(0, |ids| ids.as_block().len()))
    }

    /// The application bytes. Validation rejects totals above [`MAX_PROPERTY_BYTES`].
    fn application_len(&self) -> usize {
        let field = |v: &Option<SharedBytes>| v.as_ref().map_or(0, |v| 3 + v.len());
        property_bytes(
            2 * usize::from(self.payload_format_indicator.is_some()),
            field(&self.content_type),
            field(&self.response_topic),
            field(&self.correlation_data),
            self.user_properties.as_block().len(),
        )
    }

    /// The length of what [`encode_canonical`](Self::encode_canonical) writes.
    #[must_use]
    pub fn canonical_len(&self) -> usize {
        let text = |v: &Option<SharedBytes>| v.as_ref().map_or(0, |v| 2 + v.len());
        property_bytes(
            1 + usize::from(self.payload_format_indicator.is_some()),
            text(&self.content_type),
            text(&self.response_topic),
            text(&self.correlation_data),
            if self.user_properties.is_empty() {
                0
            } else {
                4 + self.user_properties.as_block().len()
            },
        )
    }

    /// Validates the properties of a message that is received or stored: it has
    /// no Subscription Identifier.
    pub fn check(&self) -> Result<(), RecipeError> {
        if self.subscription_ids.is_some() {
            return Err(RecipeError::InvalidField("subscription_identifier"));
        }
        self.check_copy()
    }

    /// Validates all field domains and profile bounds, for the copy of a
    /// receiver.
    pub fn check_copy(&self) -> Result<(), RecipeError> {
        if self.payload_format_indicator.is_some_and(|v| v > 1) {
            return Err(RecipeError::InvalidField("payload_format_indicator"));
        }
        if let Some(value) = &self.content_type
            && !valid_mqtt_utf8(value.as_slice())
        {
            return Err(RecipeError::InvalidField("content_type"));
        }
        if let Some(value) = &self.response_topic
            && !valid_response_topic(value.as_slice())
        {
            return Err(RecipeError::InvalidField("response_topic"));
        }
        if let Some(value) = &self.correlation_data
            && value.len() > usize::from(u16::MAX)
        {
            return Err(RecipeError::InvalidField("correlation_data"));
        }
        for (name, value) in self.user_properties.iter() {
            if !valid_mqtt_utf8(name) || !valid_mqtt_utf8(value) {
                return Err(RecipeError::InvalidField("user_property"));
            }
        }
        if self.application_len() > MAX_PROPERTY_BYTES {
            return Err(RecipeError::InvalidField("publish_properties_size"));
        }
        Ok(())
    }

    /// Validates payload consistency with Payload Format Indicator (`0x01 == 1`
    /// requires RFC 3629 UTF-8 payload per MQTT 5.0 section 3.3.2.3.2).
    pub fn check_payload(&self, payload: &[u8]) -> Result<(), RecipeError> {
        if self.payload_format_indicator == Some(1) && core::str::from_utf8(payload).is_err() {
            return Err(RecipeError::InvalidField("payload_format_invalid"));
        }
        Ok(())
    }

    /// Appends the unique canonical byte representation of these properties.
    pub fn encode_canonical(&self, out: &mut impl Sink) -> Result<(), RecipeError> {
        self.check()?;
        self.encode(out);
        Ok(())
    }

    /// Writes them, checked or not.
    pub fn encode(&self, out: &mut impl Sink) {
        let mut flags = 0u8;
        if self.payload_format_indicator.is_some() {
            flags |= FLAG_PAYLOAD_FORMAT;
        }
        if self.content_type.is_some() {
            flags |= FLAG_CONTENT_TYPE;
        }
        if self.response_topic.is_some() {
            flags |= FLAG_RESPONSE_TOPIC;
        }
        if self.correlation_data.is_some() {
            flags |= FLAG_CORRELATION_DATA;
        }
        if !self.user_properties.is_empty() {
            flags |= FLAG_USER_PROPERTIES;
        }
        out.push(flags);
        if let Some(pfi) = self.payload_format_indicator {
            out.push(pfi);
        }
        if let Some(value) = &self.content_type {
            out.extend_from_slice(&(value.len() as u16).to_be_bytes());
            out.extend_from_slice(value.as_slice());
        }
        if let Some(value) = &self.response_topic {
            out.extend_from_slice(&(value.len() as u16).to_be_bytes());
            out.extend_from_slice(value.as_slice());
        }
        if let Some(value) = &self.correlation_data {
            out.extend_from_slice(&(value.len() as u16).to_be_bytes());
            out.extend_from_slice(value.as_slice());
        }
        if !self.user_properties.is_empty() {
            let block = self.user_properties.as_block();
            out.extend_from_slice(&(block.len() as u32).to_be_bytes());
            out.extend_from_slice(block);
        }
    }

    /// Decodes the unique canonical byte representation, refusing non-canonical
    /// flags, trailing bytes, or out-of-bounds values.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self, RecipeError> {
        let props = Self::decode(bytes)?;
        props.check()?;
        Ok(props)
    }

    /// Reads what [`Self::encode`] writes; [`Self::check`] is yet to do.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecipeError> {
        let mut reader = Reader { bytes };
        let flags = reader.u8()?;
        if flags & !ALL_FLAGS != 0 {
            return Err(RecipeError::InvalidField("publish_properties_flags"));
        }
        let payload_format_indicator = if flags & FLAG_PAYLOAD_FORMAT != 0 {
            let v = reader.u8()?;
            if v > 1 {
                return Err(RecipeError::InvalidField("payload_format_indicator"));
            }
            Some(v)
        } else {
            None
        };
        let content_type = if flags & FLAG_CONTENT_TYPE != 0 {
            let len = usize::from(reader.u16()?);
            let slice = reader.take(len)?;
            Some(
                SharedBytes::copy_from(slice, MAX_PROPERTY_BYTES)
                    .map_err(|_| RecipeError::InvalidField("publish_properties_size"))?,
            )
        } else {
            None
        };
        let response_topic = if flags & FLAG_RESPONSE_TOPIC != 0 {
            let len = usize::from(reader.u16()?);
            let slice = reader.take(len)?;
            Some(
                SharedBytes::copy_from(slice, MAX_PROPERTY_BYTES)
                    .map_err(|_| RecipeError::InvalidField("publish_properties_size"))?,
            )
        } else {
            None
        };
        let correlation_data = if flags & FLAG_CORRELATION_DATA != 0 {
            let len = usize::from(reader.u16()?);
            let slice = reader.take(len)?;
            Some(
                SharedBytes::copy_from(slice, MAX_PROPERTY_BYTES)
                    .map_err(|_| RecipeError::InvalidField("publish_properties_size"))?,
            )
        } else {
            None
        };
        let user_properties = if flags & FLAG_USER_PROPERTIES != 0 {
            let len = reader.u32()? as usize;
            if len == 0 || len > MAX_PROPERTY_BYTES {
                return Err(RecipeError::InvalidField("publish_properties_size"));
            }
            UserProperties::from_block(reader.take(len)?)?
        } else {
            UserProperties::default()
        };
        if !reader.bytes.is_empty() {
            return Err(RecipeError::TrailingBytes);
        }
        Ok(Self {
            payload_format_indicator,
            content_type,
            response_topic,
            correlation_data,
            user_properties,
            subscription_ids: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_shared_fields_must_not_wrap() {
        let n = usize::MAX / 3 + 1;
        assert_eq!(property_bytes(1, n, n, n, 0), usize::MAX);
    }

    #[test]
    fn group_allowance_must_not_wrap() {
        let copies = CopyProperties {
            message: Some(Arc::new(PublishProperties {
                payload_format_indicator: Some(1),
                ..Default::default()
            })),
            of_groups: usize::MAX,
            ..Default::default()
        };
        assert_eq!(copies.most(), usize::MAX);
    }

    fn sb(s: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(s, MAX_PROPERTY_BYTES).unwrap()
    }

    #[test]
    fn canonical_round_trip_preserves_every_property_and_order() {
        let props = PublishProperties {
            payload_format_indicator: Some(1),
            content_type: Some(sb(b"application/json")),
            response_topic: Some(sb(b"replies/client-1")),
            correlation_data: Some(sb(&[0x00, 0xfe, 0x01, 0xff])),
            user_properties: UserProperties::from_pairs([
                (sb(b"trace"), sb(b"first")),
                (sb(b"trace"), sb(b"second")),
                (sb(b"env"), sb(b"arm64")),
            ])
            .unwrap(),
            subscription_ids: None,
        };
        let mut encoded = Vec::new();
        props.encode_canonical(&mut encoded).unwrap();
        let decoded = PublishProperties::decode_canonical(&encoded).unwrap();
        assert_eq!(decoded, props);
        assert_eq!(props.canonical_len(), encoded.len());
        assert_eq!(PublishProperties::default().canonical_len(), 1);
        assert_eq!(
            props.wire_len(),
            2 + (3 + 16) + (3 + 16) + (3 + 4) + (5 + 5 + 5) + (5 + 5 + 6) + (5 + 3 + 5)
        );
        for cut in 0..encoded.len() {
            assert!(PublishProperties::decode_canonical(&encoded[..cut]).is_err());
        }
        let mut trailing = encoded.clone();
        trailing.push(0);
        assert_eq!(
            PublishProperties::decode_canonical(&trailing),
            Err(RecipeError::TrailingBytes)
        );
    }

    /// The copy of a receiver has the properties of the message and its own
    /// identifiers, and the message stays as it was.
    #[test]
    fn a_copy_adds_its_identifiers_to_the_properties_of_the_message() {
        use crate::subscription_id::{MAX_SUBSCRIPTION_ID, SubscriptionId};
        let one = || SubscriptionId::new(200).map(SubscriptionIds::one);
        let message = Arc::new(PublishProperties {
            content_type: Some(sb(b"text")),
            user_properties: UserProperties::from_pairs([(sb(b"a"), sb(b"1"))]).unwrap(),
            ..Default::default()
        });
        let copy = PublishProperties::of_copy(Some(message.clone()), one()).unwrap();
        assert_eq!(copy.wire_len(), message.wire_len() + 3);
        assert_eq!(copy.canonical_len(), message.canonical_len());
        assert_eq!(copy.user_properties, message.user_properties);
        assert_eq!(message.subscription_ids, None);
        // It is never that of a message for all.
        assert!(message.check().is_ok() && copy.check().is_err());
        assert!(copy.check_copy().is_ok());
        assert!(copy.encode_canonical(&mut Vec::new()).is_err());
        let same = PublishProperties::of_copy(Some(message.clone()), None).unwrap();
        assert!(Arc::ptr_eq(&same, &message));

        let alone = PublishProperties::of_copy(None, one()).unwrap();
        assert_eq!((alone.is_empty(), alone.wire_len()), (false, 3));
        assert_eq!(PublishProperties::of_copy(None, None), None);

        // Of the copies of this message, that of the receiver 2 alone has one.
        let id = SubscriptionId::new(200).unwrap();
        let copies = CopyProperties {
            message: Some(message.clone()),
            identifiers: ReceiverIds::new(alloc::vec![(SessionId::new(2), id)]).unwrap(),
            of_groups: 0,
        };
        let [first, second] = [1, 2].map(|of| copies.of(SessionId::new(of)).unwrap());
        assert!(Arc::ptr_eq(&first, &message));
        assert_eq!(second, copy);
        let length = |of| copies.wire_len_of(SessionId::new(of), None);
        assert_eq!([1, 2].map(length), [first.wire_len(), second.wire_len()]);
        assert!(copies.most() > second.wire_len());

        // Its copies for groups have the identifier of the group alone, or none.
        for id in [0, 1, MAX_SUBSCRIPTION_ID].map(SubscriptionId::new) {
            let group = GroupCopy::new(id);
            assert_eq!(group.identifier(), id);
            let copies = CopyProperties {
                of_groups: group.wire_len(),
                ..copies.clone()
            };
            let copy = copies.of_copy(SessionId::new(2), Some(group)).unwrap();
            let ids = copy.subscription_ids.iter().flat_map(SubscriptionIds::iter);
            assert!(ids.eq(id));
            let length = copies.wire_len_of(SessionId::new(2), Some(group));
            assert_eq!(copy.wire_len(), length);
            assert!(copies.most() >= length);
        }
    }

    /// The pairs keep their order and their duplicates, empty names and
    /// values among them, in one block encoded as in the packet.
    #[test]
    fn user_properties_are_one_block_of_the_packet() {
        let pairs: [(&[u8], &[u8]); 4] = [(b"a", b"1"), (b"", b""), (b"a", b"1"), (b"b", b"22")];
        let properties = UserProperties::from_pairs(pairs).unwrap();
        let block = b"\x26\0\x01a\0\x011\x26\0\0\0\0\x26\0\x01a\0\x011\x26\0\x01b\0\x0222";
        assert_eq!(properties.as_block(), block);
        assert_eq!(UserProperties::from_block(block).unwrap(), properties);
        assert!(properties.iter().eq(pairs));
        assert_eq!((properties.len(), properties.is_empty()), (4, false));
        assert!(UserProperties::default().is_empty());
        // Only whole pairs: a cut block is refused, but between two pairs.
        for cut in 0..block.len() {
            let whole = [0, 7, 12, 19].contains(&cut);
            assert_eq!(UserProperties::from_block(&block[..cut]).is_ok(), whole);
        }
        assert!(UserProperties::from_block(b"\x27\0\0\0\0").is_err());
        let long = [(vec![b'n'; 65_536], vec![])];
        assert!(UserProperties::from_pairs(long).is_err());
        // The text is checked where the properties are.
        for pair in [(&b"\0"[..], &b"v"[..]), (b"n", b"\xff")] {
            let wrong = PublishProperties {
                user_properties: UserProperties::from_pairs([pair]).unwrap(),
                ..PublishProperties::default()
            };
            assert!(wrong.check().is_err());
        }
    }

    /// Nothing but the bytes of a packet bounds the pairs: as many as it has
    /// room for pass, one more does not.
    #[test]
    fn the_pairs_are_bounded_by_the_bytes_of_a_packet_alone() {
        let of = |pairs: usize| PublishProperties {
            user_properties: UserProperties::from_pairs(vec![(&b""[..], &b""[..]); pairs]).unwrap(),
            ..PublishProperties::default()
        };
        let most = MAX_PROPERTY_BYTES / 5;
        let mut encoded = Vec::new();
        of(most).encode_canonical(&mut encoded).unwrap();
        assert!(encoded.len() <= MAX_CANONICAL_PROPERTY_BYTES);
        let decoded = PublishProperties::decode_canonical(&encoded).unwrap();
        assert_eq!(decoded.user_properties.len(), most);
        let too_long = Err(RecipeError::InvalidField("publish_properties_size"));
        assert_eq!(of(most + 1).check(), too_long);
        encoded[1..5].copy_from_slice(&(5 * (most as u32 + 1)).to_be_bytes());
        encoded.extend_from_slice(b"\x26\0\0\0\0");
        assert_eq!(
            PublishProperties::decode_canonical(&encoded).map(|_| ()),
            too_long
        );
    }

    #[test]
    fn noncanonical_and_out_of_domain_properties_are_rejected() {
        // Unknown flag bit.
        assert!(PublishProperties::decode_canonical(&[0x20]).is_err());
        // User-properties flag set with zero pairs.
        assert!(PublishProperties::decode_canonical(&[FLAG_USER_PROPERTIES, 0, 0, 0, 0]).is_err());
        // Wildcard in response topic.
        let bad_rt = PublishProperties {
            response_topic: Some(sb(b"replies/+")),
            ..PublishProperties::default()
        };
        assert!(bad_rt.check().is_err());
        // Invalid PFI value.
        let bad_pfi = PublishProperties {
            payload_format_indicator: Some(2),
            ..PublishProperties::default()
        };
        assert!(bad_pfi.check().is_err());
        // PFI=1 checks RFC 3629 UTF-8 payload (allowing newlines).
        let utf8_pfi = PublishProperties {
            payload_format_indicator: Some(1),
            ..PublishProperties::default()
        };
        assert!(utf8_pfi.check_payload(b"{\"k\": \"v\"}\n").is_ok());
        assert!(utf8_pfi.check_payload(&[0xff, 0xfe]).is_err());
    }
}
