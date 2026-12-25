//! SipHash-1-3: a hash of 64 bits under a key of 128.

/// The state of a hash, in words of 64 bits.
#[derive(Clone, Copy)]
pub struct SipHash([u64; 4]);

impl SipHash {
    /// The state under the key `[k0, k1]`, which has absorbed nothing.
    #[inline]
    #[must_use]
    pub const fn new([k0, k1]: [u64; 2]) -> Self {
        Self([
            k0 ^ 0x736f_6d65_7073_6575,
            k1 ^ 0x646f_7261_6e64_6f6d,
            k0 ^ 0x6c79_6765_6e65_7261,
            k1 ^ 0x7465_6462_7974_6573,
        ])
    }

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
    pub fn absorb(&mut self, word: u64) {
        self.0[3] ^= word;
        self.round();
        self.0[0] ^= word;
    }

    /// The hash of `bytes`, from a state that has absorbed nothing.
    #[inline]
    #[must_use]
    pub fn hash(mut self, bytes: &[u8]) -> u64 {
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
    #[must_use]
    pub fn finish(mut self) -> u64 {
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

    /// The bytes `0..n` under the key `0..16`, as another implementation of
    /// SipHash-1-3 gives them.
    #[test]
    fn it_is_siphash_1_3() {
        let key: [u8; 16] = core::array::from_fn(|at| at as u8);
        let key = u128::from_le_bytes(key);
        let key = [key as u64, (key >> 64) as u64];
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
            assert_eq!(SipHash::new(key).hash(&bytes[..length]), hash, "{length}");
        }
    }
}
