//! What tells a message from another one under the same Packet Identifier.
//!
//! The core compares it, and a store keeps it with the exchange: a client that
//! comes back after a stop may count its identifiers from the start again. It is
//! a part of what is stored, so its function and its key never change under one
//! number of a format (`SCHEMA_VERSION`, `WAL_VERSION`).

use crate::properties::PublishProperties;
use crate::siphash::SipHash;

/// What a message says, in 64 bits: its topic, its payload, its RETAIN flag
/// and its application properties. Its expiry is left out: it is how long the
/// message is of use, not what it says.
///
/// Two messages of one digest are taken for one. The digest is no protection
/// against a client that looks for two of them: it would lose its own message.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct MessageDigest(u64);

impl MessageDigest {
    /// SipHash-1-3 under the key 0, of eight words that are each the hash of a
    /// part, or a number.
    #[must_use]
    pub fn new(
        topic: &[u8],
        payload: &[u8],
        retain: bool,
        properties: Option<&PublishProperties>,
    ) -> Self {
        const START: SipHash = SipHash::new([0; 2]);
        let hash = |bytes: &[u8]| START.hash(bytes);
        // Each part has its own word, so that nothing moves from one to the
        // next, and 0 is a part that the message does not have.
        let mut words = [hash(topic), hash(payload), u64::from(retain), 0, 0, 0, 0, 0];
        if let Some(properties) = properties {
            let field = |field: &Option<crate::packet::SharedBytes>| {
                field.as_ref().map_or(0, |bytes| hash(bytes.as_slice()))
            };
            words[3] = properties
                .payload_format_indicator
                .map_or(0, |format| 1 + u64::from(format));
            words[4] = field(&properties.content_type);
            words[5] = field(&properties.response_topic);
            words[6] = field(&properties.correlation_data);
            if !properties.user_properties.is_empty() {
                words[7] = hash(properties.user_properties.as_block());
            }
        }
        let mut state = START;
        for word in words {
            state.absorb(word);
        }
        Self(state.finish())
    }

    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    #[must_use]
    pub const fn from_be_bytes(bytes: [u8; 8]) -> Self {
        Self(u64::from_be_bytes(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::packet::SharedBytes;
    use crate::properties::UserProperties;
    use alloc::vec::Vec;

    fn shared(bytes: &[u8]) -> SharedBytes {
        SharedBytes::copy_from(bytes, 64).expect("short")
    }

    /// What is stored stays readable: the digests of two messages, as another
    /// implementation gives them.
    #[test]
    fn a_digest_has_a_known_value() {
        let bare = MessageDigest::new(b"a/b", b"payload", false, None);
        let known = [0xa6, 0x4a, 0x28, 0xd8, 0x91, 0xd6, 0x61, 0xcb];
        assert_eq!(bare.to_be_bytes(), known);
        assert_eq!(MessageDigest::from_be_bytes(known), bare);
        let properties = PublishProperties {
            payload_format_indicator: Some(1),
            content_type: Some(shared(b"text")),
            response_topic: Some(shared(b"r")),
            correlation_data: Some(shared(b"c")),
            user_properties: UserProperties::from_pairs([(*b"k", *b"v")]).expect("short"),
            subscription_ids: None,
        };
        let full = MessageDigest::new(b"a/b", b"payload", true, Some(&properties));
        assert_eq!(
            full.to_be_bytes(),
            [0xd0, 0x7e, 0x4e, 0x45, 0x8d, 0x89, 0x8d, 0x8e]
        );
    }

    /// Each part of a message counts for what it is.
    #[test]
    fn a_digest_tells_each_part_of_a_message() {
        let digest = MessageDigest::new;
        let plain = PublishProperties::default();
        let with = |edit: fn(&mut PublishProperties, SharedBytes)| {
            let mut properties = plain.clone();
            edit(&mut properties, shared(b"x"));
            properties
        };
        let named = |name: &[u8], value: &[u8]| PublishProperties {
            user_properties: UserProperties::from_pairs([(name, value)]).expect("short"),
            ..plain.clone()
        };
        let properties = [
            with(|p, _| p.payload_format_indicator = Some(0)),
            with(|p, _| p.payload_format_indicator = Some(1)),
            with(|p, x| p.content_type = Some(x)),
            with(|p, x| p.response_topic = Some(x)),
            with(|p, x| p.correlation_data = Some(x)),
            named(b"x", b""),
            named(b"", b"x"),
        ];
        let mut digests = Vec::from([
            digest(b"t", b"p", false, None),
            digest(b"t", b"p", true, None),
            digest(b"tp", b"", false, None),
            digest(b"", b"tp", false, None),
        ]);
        digests.extend(
            properties
                .iter()
                .map(|p| digest(b"t", b"p", false, Some(p))),
        );
        for (at, one) in digests.iter().enumerate() {
            assert!(!digests[..at].contains(one), "digest {at}");
        }
        // The same message, read twice: with no property, or with an empty list.
        assert_eq!(digest(b"t", b"p", false, None), digests[0]);
        assert_eq!(digest(b"t", b"p", false, Some(&plain)), digests[0]);
    }
}
