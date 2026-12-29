//! Kani proofs of `mqttiumd_checksum::by_table` against the definition of CRC-32C,
//! one bit after the other. `README.md` says what they show together.
//!
//! No `unsafe` and no stubs are used in this crate. Kani does not run the
//! instruction of the processor: see `README.md`.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_checksum::by_table;

    /// The definition, for one bit: the remainder by the reflected polynomial.
    fn one_bit(state: u32) -> u32 {
        (state >> 1) ^ (0x82F6_3B78 * (state & 1))
    }

    /// The definition, for bytes.
    fn by_definition(mut state: u32, bytes: &[u8]) -> u32 {
        for &byte in bytes {
            state ^= u32::from(byte);
            for _ in 0..8 {
                state = one_bit(state);
            }
        }
        state
    }

    /// Eight bytes, all zero but this one.
    fn alone(at: usize, byte: u8) -> [u8; 8] {
        let mut bytes = [0; 8];
        bytes[at] = byte;
        bytes
    }

    #[kani::proof]
    fn one_bit_of_the_definition_is_additive() {
        let (a, b): (u32, u32) = kani::any();
        assert!(
            one_bit(a ^ b) == one_bit(a) ^ one_bit(b),
            "K1: a step of the definition is additive"
        );
    }

    #[kani::proof]
    #[kani::unwind(9)]
    fn one_byte_gives_the_definition() {
        let (state, byte): (u32, u8) = kani::any();
        assert!(
            by_table(state, &[byte]) == by_definition(state, &[byte]),
            "K2: a byte gives what the definition says, from any state"
        );
    }

    /// The byte comes from the word or, in the first four places, from the state.
    #[kani::proof]
    #[kani::unwind(9)]
    fn a_byte_alone_among_eight_gives_the_definition() {
        let (at, byte): (usize, u8) = kani::any();
        let by_the_state: bool = kani::any();
        kani::assume(at < if by_the_state { 4 } else { 8 });
        kani::cover!(at == 3 && by_the_state);
        kani::cover!(at == 7);
        let (state, bytes) = if by_the_state {
            (u32::from(byte) << (8 * at), [0; 8])
        } else {
            (0, alone(at, byte))
        };
        assert!(
            by_table(state, &bytes) == by_definition(state, &bytes),
            "K3: a byte alone among eight gives what the definition says"
        );
    }
}
