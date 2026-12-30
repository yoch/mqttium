//! CRC-32C (Castagnoli, the reflected polynomial `0x82F63B78`): the check of the
//! records of the log, and of each content that a file holds.
//!
//! The processors that have an instruction for it use it. The others, and the
//! proofs, take the tables. Both give the same result.
#![deny(unsafe_code)]

/// The CRC-32C of `bytes`.
#[must_use]
#[inline]
pub fn crc32c(bytes: &[u8]) -> u32 {
    !by_instruction(!0, bytes).unwrap_or_else(|| by_table(!0, bytes))
}

/// `state` carried over `bytes` by the instruction of the processor, or nothing
/// if this one does not have it.
#[inline]
fn by_instruction(state: u32, bytes: &[u8]) -> Option<u32> {
    #[cfg(all(not(kani), any(target_arch = "aarch64", target_arch = "x86_64")))]
    if instruction::is_there() {
        // SAFETY: all that `carry` asks of its caller is a processor that has
        // the instruction, and this one just answered that it does.
        #[allow(unsafe_code)]
        return Some(unsafe { instruction::carry(state, bytes) });
    }
    let _ = (state, bytes);
    None
}

#[cfg(all(not(kani), target_arch = "aarch64"))]
mod instruction {
    use std::arch::aarch64::{__crc32cb, __crc32cd};

    #[inline]
    pub fn is_there() -> bool {
        std::arch::is_aarch64_feature_detected!("crc")
    }

    #[target_feature(enable = "crc")]
    pub fn carry(mut state: u32, bytes: &[u8]) -> u32 {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            state = __crc32cd(state, u64::from_le_bytes(*word));
        }
        for &byte in rest {
            state = __crc32cb(state, byte);
        }
        state
    }
}

#[cfg(all(not(kani), target_arch = "x86_64"))]
mod instruction {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

    #[inline]
    pub fn is_there() -> bool {
        std::arch::is_x86_feature_detected!("sse4.2")
    }

    #[target_feature(enable = "sse4.2")]
    pub fn carry(state: u32, bytes: &[u8]) -> u32 {
        let (words, rest) = bytes.as_chunks::<8>();
        // The instruction leaves the upper half of its result at zero.
        let mut wide = u64::from(state);
        for word in words {
            wide = _mm_crc32_u64(wide, u64::from_le_bytes(*word));
        }
        let mut state = wide as u32;
        for &byte in rest {
            state = _mm_crc32_u8(state, byte);
        }
        state
    }
}

const TABLES: [[u32; 256]; 8] = {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1usize;
    while t < 8 {
        let mut i = 0usize;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = tables[0][(prev & 0xff) as usize] ^ (prev >> 8);
            i += 1;
        }
        t += 1;
    }
    tables
};

/// `crc` carried over `bytes` by the tables, eight bytes at a time. Public for
/// its proof (`proofs/checksum`).
#[must_use]
pub fn by_table(mut crc: u32, bytes: &[u8]) -> u32 {
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = TABLES[7][(lo & 0xff) as usize]
            ^ TABLES[6][((lo >> 8) & 0xff) as usize]
            ^ TABLES[5][((lo >> 16) & 0xff) as usize]
            ^ TABLES[4][(lo >> 24) as usize]
            ^ TABLES[3][(hi & 0xff) as usize]
            ^ TABLES[2][((hi >> 8) & 0xff) as usize]
            ^ TABLES[1][((hi >> 16) & 0xff) as usize]
            ^ TABLES[0][(hi >> 24) as usize];
    }
    for &b in chunks.remainder() {
        crc = TABLES[0][((crc ^ u32::from(b)) & 0xff) as usize] ^ (crc >> 8);
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::{by_instruction, by_table, crc32c};

    /// The definition: one bit after the other.
    fn by_definition(mut state: u32, bytes: &[u8]) -> u32 {
        for &byte in bytes {
            state ^= u32::from(byte);
            for _ in 0..8 {
                state = (state >> 1) ^ (0x82F6_3B78 * (state & 1));
            }
        }
        state
    }

    /// The tests are played on processors that have the instruction, or on a
    /// 32-bit one, for which the broker has the tables alone.
    fn instruction(state: u32, bytes: &[u8]) -> u32 {
        let found = by_instruction(state, bytes);
        if cfg!(target_pointer_width = "32") {
            assert_eq!(found, None);
            return by_table(state, bytes);
        }
        found.expect("a processor with the instruction")
    }

    #[test]
    fn the_known_values() {
        let rising: Vec<u8> = (0..32).collect();
        let falling: Vec<u8> = (0..32).rev().collect();
        for (bytes, check) in [
            (&b""[..], 0),
            (b"123456789", 0xE306_9283),
            (&[0; 32], 0x8A91_36AA),
            (&[0xFF; 32], 0x62A8_AB43),
            (&rising, 0x46DD_794E),
            (&falling, 0x113F_DB5C),
        ] {
            assert_eq!(crc32c(bytes), check);
            assert_eq!(!by_table(!0, bytes), check);
        }
    }

    /// Both sides are sums without carry of what each bit gives alone: when they
    /// agree on each bit, and on none, they agree on every state and word.
    #[test]
    fn each_bit_of_a_state_and_of_a_word_counts_as_the_definition_says() {
        let states = (0..32).map(|bit| (1u32 << bit, 0u64));
        let words = (0..64).map(|bit| (0u32, 1u64 << bit));
        for (state, word) in states.chain(words).chain([(0, 0)]) {
            let bytes = word.to_le_bytes();
            let expected = by_definition(state, &bytes);
            assert_eq!(instruction(state, &bytes), expected, "{state:x} {word:x}");
            assert_eq!(by_table(state, &bytes), expected, "{state:x} {word:x}");
        }
        let states = (0..32).map(|bit| (1u32 << bit, 0u8));
        let bytes = (0..8).map(|bit| (0u32, 1u8 << bit));
        for (state, byte) in states.chain(bytes).chain([(0, 0)]) {
            let expected = by_definition(state, &[byte]);
            assert_eq!(instruction(state, &[byte]), expected, "{state:x} {byte:x}");
            assert_eq!(by_table(state, &[byte]), expected, "{state:x} {byte:x}");
        }
    }

    #[test]
    fn every_length_and_every_start() {
        let bytes: Vec<u8> = (0..300u32)
            .map(|at| (at.wrapping_mul(2_654_435_761) >> 24) as u8)
            .collect();
        for start in 0..9 {
            for end in start..=bytes.len() {
                let part = &bytes[start..end];
                let expected = by_definition(!0, part);
                assert_eq!(instruction(!0, part), expected, "{start}..{end}");
                assert_eq!(by_table(!0, part), expected, "{start}..{end}");
            }
        }
    }
}
