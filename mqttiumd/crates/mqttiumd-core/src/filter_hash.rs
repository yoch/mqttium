//! The hash that places the exact topic filters in the route index.
//!
//! Clients choose their filters. Under a fixed hash one of them could pick
//! filters that all land in one place of the table, and most lookups would
//! walk them. The hash is SipHash-1-3 under a secret of the run, so that a
//! client cannot predict where a filter lands. Nothing more is asked of it:
//! two filters of one hash are told apart by their bytes.

use crate::contract::flat_map::FlatKey;
use crate::contract::siphash::SipHash;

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
        FilterHash(SipHash::new(self.0).hash(bytes))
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
