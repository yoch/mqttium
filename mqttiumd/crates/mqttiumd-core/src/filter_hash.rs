//! The hash that places the exact topic filters in the route index.
//!
//! Clients choose their filters. Under a fixed hash one of them could pick
//! filters that all land in one place of the table, and most lookups would
//! walk them. The hash is SipHash-1-3 under a secret of the run, so that a
//! client cannot predict where a filter lands. Nothing more is asked of it:
//! two filters of one hash are told apart by their bytes.
//!
//! The same hash tells the content of a message at QoS 2 (`MessageDigest`).
//! There, two contents of one digest are not told apart.

use crate::contract::flat_map::FlatKey;
use crate::contract::packet::SharedBytes;
use crate::contract::properties::PublishProperties;

/// The secret of a run that places the topic filters. The runtime draws it,
/// since the core has no source of randomness, and gives it to the owner in
/// its configuration. No effect depends on it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FilterKey([u64; 2]);

impl core::fmt::Debug for FilterKey {
    /// Without the secret.
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("FilterKey")
    }
}

impl FilterKey {
    #[must_use]
    pub const fn new(secret: [u8; 16]) -> Self {
        let secret = u128::from_le_bytes(secret);
        Self([secret as u64, (secret >> 64) as u64])
    }

    /// The SipHash-1-3 of `bytes` under this key.
    pub(crate) fn hash(self, bytes: &[u8]) -> FilterHash {
        FilterHash(self.state().hash(bytes))
    }

    fn state(self) -> State {
        let [k0, k1] = self.0;
        State([
            k0 ^ 0x736f_6d65_7073_6575,
            k1 ^ 0x646f_7261_6e64_6f6d,
            k0 ^ 0x6c79_6765_6e65_7261,
            k1 ^ 0x7465_6462_7974_6573,
        ])
    }
}

/// The hash of a filter. It is spread already: a map takes it as it is.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) struct FilterHash(u64);

impl FlatKey for FilterHash {
    fn flat_hash(self) -> u64 {
        self.0
    }
}

/// What a message says, in 64 bits: its topic, its payload, its RETAIN flag
/// and its application properties. Its expiry is left out: it is how long the
/// message is of use, not what it says.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct MessageDigest(u64);

impl MessageDigest {
    pub(crate) fn new(
        key: FilterKey,
        topic: &[u8],
        payload: &[u8],
        retain: bool,
        properties: Option<&PublishProperties>,
    ) -> Self {
        let hash = |bytes: &[u8]| key.state().hash(bytes);
        // Each part has its own word, so that nothing moves from one to the
        // next, and 0 is a part that the message does not have.
        let mut words = [hash(topic), hash(payload), u64::from(retain), 0, 0, 0, 0, 0];
        if let Some(properties) = properties {
            let field =
                |field: &Option<SharedBytes>| field.as_ref().map_or(0, |b| hash(b.as_slice()));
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
        let mut state = key.state();
        for word in words {
            state.absorb(word);
        }
        Self(state.finish())
    }
}

struct State([u64; 4]);

impl State {
    #[inline]
    fn round(&mut self) {
        let [mut a, mut b, mut c, mut d] = self.0;
        a = a.wrapping_add(b);
        c = c.wrapping_add(d);
        b = b.rotate_left(13) ^ a;
        d = d.rotate_left(16) ^ c;
        a = a.rotate_left(32);
        c = c.wrapping_add(b);
        a = a.wrapping_add(d);
        b = b.rotate_left(17) ^ c;
        d = d.rotate_left(21) ^ a;
        c = c.rotate_left(32);
        self.0 = [a, b, c, d];
    }

    #[inline]
    fn absorb(&mut self, word: u64) {
        self.0[3] ^= word;
        self.round();
        self.0[0] ^= word;
    }

    /// The hash of `bytes`, from a state that has absorbed nothing.
    fn hash(mut self, bytes: &[u8]) -> u64 {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.absorb(u64::from_le_bytes(*word));
        }
        // The last word: the bytes left, and the length in its high byte.
        let mut last = (bytes.len() as u64) << 56;
        for (at, &byte) in rest.iter().enumerate() {
            last |= u64::from(byte) << (8 * at);
        }
        self.absorb(last);
        self.finish()
    }

    #[inline]
    fn finish(mut self) -> u64 {
        self.0[2] ^= 0xff;
        self.round();
        self.round();
        self.round();
        let [a, b, c, d] = self.0;
        a ^ b ^ c ^ d
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::properties::UserProperties;
    use alloc::vec::Vec;

    /// The bytes `0..n` under the key `0..16`, as another implementation of
    /// SipHash-1-3 gives them.
    #[test]
    fn it_is_siphash_1_3() {
        let key = FilterKey::new(core::array::from_fn(|at| at as u8));
        let bytes: [u8; 63] = core::array::from_fn(|at| at as u8);
        for (length, hash) in [
            (0, 0xabac_0158_050f_c4dc),
            (1, 0xc9f4_9bf3_7d57_ca93),
            (7, 0xd392_7d98_9bb1_1140),
            (8, 0x3690_9511_8d29_9a8e),
            (9, 0x25a4_8eb3_6c06_3de4),
            (15, 0xd320_d86d_2a51_9956),
            (16, 0xcc4f_dd1a_7d90_8b66),
            (63, 0x9d19_9062_b7bb_b3a8),
        ] {
            assert_eq!(key.hash(&bytes[..length]).0, hash, "{length} bytes");
        }
    }

    /// Each part of a message counts for what it is.
    #[test]
    fn a_digest_tells_each_part_of_a_message() {
        let key = FilterKey::new([7; 16]);
        let shared = |bytes: &[u8]| SharedBytes::copy_from(bytes, 64).expect("short");
        let digest = |topic: &[u8], payload: &[u8], retain, properties| {
            MessageDigest::new(key, topic, payload, retain, properties)
        };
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
