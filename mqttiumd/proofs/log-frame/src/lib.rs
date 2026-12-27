//! Kani proofs of `.mlog` write-ahead log framing (`mqttiumd_store_api::log_frame`):
//!
//! 1. Constant-time footer tag comparison (`tags_equal`).
//! 2. 44-byte WAL segment header validation (`encode_wal_header_with`,
//!    `decode_wal_header_with`) including in-place seal (`0x0001` -> `0x0007`),
//!    truncation, trailing bytes, magic/version/flags refusal, and single-byte
//!    tamper detection under an assumed collision-resistant checksum.
//! 3. Single-frame boundary validation (`read_frame_step`, called directly by
//!    `replay_wal` in `mqttiumd-store-volatile::log`):
//!    - totality, pre-allocation bound, and bounded length on arbitrary
//!      0..=34-byte inputs with unconstrained checksum and tag outputs;
//!    - exact round-trip of `finish_frame_with` + `stamp_frame_tag` ->
//!      `read_frame_step` with optional trailing bytes;
//!    - a frame cut at any byte offset (EOF truncation or zero-filled
//!      preallocated tail) is never taken for a whole frame of another length;
//!    - flipping any byte of a frame prevents it from being accepted as whole.
//! 4. Sector-straddling cut-write bounds (`cut_write_span`, called directly by
//!    `is_cut_write`): exact `lost` bitmask and `scan_end` across 512-byte
//!    sector boundaries for every legal frame length `2..=MAX_FRAME_BYTES`.
//! 5. Conflicting-footer detection (`window_has_conflicting_footer`, called
//!    directly by `has_conflicting_frame_footer`):
//!    - interior damage before a committed second frame is always detected as
//!      conflicting (so `is_cut_write` returns `false` and recovery refuses
//!      with `Corrupt` rather than truncating committed frames);
//!    - tampering with a frame's 4-byte length header against its intact footer
//!      without a matching `lost` sector mask is detected as conflicting.
//!
//! No `unsafe` and no stubs are used anywhere in this crate. Checksum
//! collision-resistance (CRC-32C) and 96-bit keyed footer-tag unforgeability
//! (HMAC-SHA-256) are assumed via the `crc` and `tag` parameters of the
//! production functions and documented in `README.md`.

#[cfg(kani)]
mod harnesses {
    use mqttiumd_contract::ids::StoreIncarnation;
    use mqttiumd_store_api::log_frame::{
        FOOTER_TAG_LEN, FRAME_FOOTER_MAGIC, FRAME_HEADER_LEN, FRAME_OVERHEAD, FrameBuffer,
        FrameStep, HeaderError, MAX_FRAME_BYTES, SECTOR_BYTES, WAL_FLAG_KEYED_FOOTERS,
        WAL_FLAG_SEALED, WAL_HEADER_LEN, WAL_VERSION, cut_write_span, decode_wal_header_with,
        encode_wal_header_with, finish_frame_with, read_frame_step, stamp_frame_tag, tags_equal,
        window_has_conflicting_footer,
    };

    struct StackFrameBuf {
        data: [u8; 36],
        len: usize,
    }

    impl StackFrameBuf {
        fn new() -> Self {
            Self {
                data: [0u8; 36],
                len: 0,
            }
        }

        fn as_slice(&self) -> &[u8] {
            &self.data[..self.len]
        }
    }

    impl FrameBuffer for StackFrameBuf {
        fn prepare(&mut self, len: usize) -> Option<&mut [u8]> {
            if len > self.data.len() {
                return None;
            }
            self.len = len;
            Some(&mut self.data[..len])
        }
    }

    /// Builds a genuine framed record at `pos` into a fixed stack array (no heap
    /// allocation), stamping its footer tag via the production `stamp_frame_tag`.
    fn build_frame<const BODY: usize, const TOTAL: usize>(
        pos: u64,
        body: &[u8; BODY],
        crc_val: u32,
        tag_val: [u8; FOOTER_TAG_LEN],
    ) -> [u8; TOTAL] {
        let mut buf = [0u8; TOTAL];
        let len_u32 = BODY as u32;
        buf[0..4].copy_from_slice(&len_u32.to_be_bytes());
        buf[4..4 + BODY].copy_from_slice(body);
        buf[4 + BODY..8 + BODY].copy_from_slice(&crc_val.to_be_bytes());
        buf[8 + BODY..12 + BODY].copy_from_slice(&len_u32.to_be_bytes());
        buf[TOTAL - 4..TOTAL].copy_from_slice(FRAME_FOOTER_MAGIC);
        stamp_frame_tag(&mut buf, pos, |_, _| tag_val);
        buf
    }

    fn all_zero(slice: &[u8]) -> bool {
        let mut i = 0;
        while i < slice.len() {
            if slice[i] != 0 {
                return false;
            }
            i += 1;
        }
        true
    }

    /// Runs the production `read_frame_step` directly against an in-memory slice
    /// starting at logical file offset `pos`.
    fn step_on_slice(
        slice: &[u8],
        pos: u64,
        frame_buf: &mut StackFrameBuf,
        crc: &impl Fn(&[u8]) -> u32,
        tag: &impl Fn(u64, u32) -> [u8; FOOTER_TAG_LEN],
    ) -> FrameStep {
        let file_len = pos + slice.len() as u64;
        let mut cursor = 0usize;
        let read_exact = |cur: &mut usize, dst: &mut [u8]| -> Result<(), ()> {
            let end = cur.checked_add(dst.len()).ok_or(())?;
            if end > slice.len() {
                return Err(());
            }
            dst.copy_from_slice(&slice[*cur..end]);
            *cur = end;
            Ok(())
        };
        let rest_is_zero = |_cur: &mut usize, from: u64| -> Result<bool, ()> {
            let rel = usize::try_from(from.checked_sub(pos).ok_or(())?).map_err(|_| ())?;
            if rel > slice.len() {
                return Err(());
            }
            Ok(all_zero(&slice[rel..]))
        };
        read_frame_step(
            &mut cursor,
            pos..file_len,
            frame_buf,
            read_exact,
            rest_is_zero,
            crc,
            tag,
        )
        .expect("in-memory bounded slice read cannot fail")
    }

    /// Returns a 12-byte tag guaranteed not to equal the 12 bytes at
    /// `tag_rel..tag_rel + 12` inside `buf` (if in bounds), modeling
    /// unforgeability of the 96-bit keyed HMAC for non-genuine `(offset, len)`.
    fn unforgeable_tag(
        base: u64,
        buf: &[u8],
        frame_start: u64,
        body_len: u32,
    ) -> [u8; FOOTER_TAG_LEN] {
        let mut tag = [0xA5u8; FOOTER_TAG_LEN];
        if let Some(rel_start) = frame_start.checked_sub(base)
            && let Some(tag_off) = rel_start
                .checked_add(FRAME_HEADER_LEN)
                .and_then(|v| v.checked_add(u64::from(body_len)))
                .and_then(|v| v.checked_add(8))
            && let Ok(idx) = usize::try_from(tag_off)
            && idx < buf.len()
        {
            tag[0] = buf[idx].wrapping_add(1);
        }
        tag
    }

    fn bytes_eq_fixed_8(a: &[u8], b: &[u8]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut i = 0;
        while i < a.len() {
            if a[i] != b[i] {
                return false;
            }
            i += 1;
        }
        true
    }

    fn key_eq(a: &[u8; 16], b: &[u8; 16]) -> bool {
        u64::from_be_bytes([a[0], a[1], a[2], a[3], a[4], a[5], a[6], a[7]])
            == u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
            && u64::from_be_bytes([a[8], a[9], a[10], a[11], a[12], a[13], a[14], a[15]])
                == u64::from_be_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]])
    }

    fn eq_header_outside_flags(a: &[u8], b: &[u8; 44]) -> bool {
        a.len() == 40
            && u32::from_be_bytes([a[0], a[1], a[2], a[3]])
                == u32::from_be_bytes([b[0], b[1], b[2], b[3]])
            && u16::from_be_bytes([a[4], a[5]]) == u16::from_be_bytes([b[4], b[5]])
            && u64::from_be_bytes([a[8], a[9], a[10], a[11], a[12], a[13], a[14], a[15]])
                == u64::from_be_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]])
            && u64::from_be_bytes([a[16], a[17], a[18], a[19], a[20], a[21], a[22], a[23]])
                == u64::from_be_bytes([b[16], b[17], b[18], b[19], b[20], b[21], b[22], b[23]])
            && u64::from_be_bytes([a[24], a[25], a[26], a[27], a[28], a[29], a[30], a[31]])
                == u64::from_be_bytes([b[24], b[25], b[26], b[27], b[28], b[29], b[30], b[31]])
            && u64::from_be_bytes([a[32], a[33], a[34], a[35], a[36], a[37], a[38], a[39]])
                == u64::from_be_bytes([b[32], b[33], b[34], b[35], b[36], b[37], b[38], b[39]])
    }

    // -------------------------------------------------------------------------
    // Property 1: Constant-time footer tag comparison
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(14)]
    fn tags_equal_is_exact() {
        let a: [u8; FOOTER_TAG_LEN] = kani::any();
        let b: [u8; FOOTER_TAG_LEN] = kani::any();
        let la: usize = kani::any();
        let lb: usize = kani::any();
        kani::assume(la <= FOOTER_TAG_LEN && lb <= FOOTER_TAG_LEN);

        let got = tags_equal(&a[..la], &b[..lb]);
        let mut expected = la == lb;
        let mut i = 0;
        while i < la && i < lb {
            if a[i] != b[i] {
                expected = false;
            }
            i += 1;
        }
        assert!(
            got == expected,
            "F1a: tags_equal returns true iff slices have equal length and identical bytes"
        );
        kani::cover!(la == FOOTER_TAG_LEN && got, "F1-equal-12");
        kani::cover!(
            la == FOOTER_TAG_LEN && lb == FOOTER_TAG_LEN && !got && a[11] != b[11],
            "F1-diff-last-byte"
        );
        kani::cover!(la != lb && !got, "F1-diff-len");
    }

    // -------------------------------------------------------------------------
    // Property 2: WAL 44-byte segment header (encode, decode, seal, tamper)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(6)]
    fn wal_header_accepts_unsealed_sealed_and_torn_seal() {
        let inc = StoreIncarnation::new(kani::any());
        let rev: u64 = kani::any();
        let key: [u8; 16] = kani::any();
        let crc_unsealed: u32 = kani::any();
        let crc_sealed: u32 = kani::any();
        let crc_other: u32 = kani::any();
        kani::assume(crc_unsealed != crc_other && crc_sealed != crc_other);

        let orig = encode_wal_header_with(inc, rev, &key, |_| crc_unsealed);
        let unsealed_flags = WAL_FLAG_KEYED_FOOTERS.to_be_bytes();
        let sealed_flags = (WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED).to_be_bytes();
        let model_crc = |covered: &[u8]| -> u32 {
            if eq_header_outside_flags(covered, &orig) {
                if covered[6] == unsealed_flags[0] && covered[7] == unsealed_flags[1] {
                    return crc_unsealed;
                }
                if covered[6] == sealed_flags[0] && covered[7] == sealed_flags[1] {
                    return crc_sealed;
                }
            }
            crc_other
        };

        let mut h = orig;
        let sealed_flag: bool = kani::any();
        let sealed_crc: bool = kani::any();
        if sealed_flag {
            h[6..8].copy_from_slice(&sealed_flags);
        }
        if sealed_crc {
            h[40..44].copy_from_slice(&crc_sealed.to_be_bytes());
        }
        let Ok(decoded) = decode_wal_header_with(&h, model_crc) else {
            panic!("F2a: legal unsealed, sealed, and torn-seal headers must decode");
        };
        assert!(
            decoded.sealed == sealed_flag
                && decoded.incarnation == inc
                && decoded.base_revision == rev
                && key_eq(&decoded.key, &key),
            "F2b: decoded WAL header matches encoded fields and seal bit"
        );
        kani::cover!(!sealed_flag && !sealed_crc, "F2-unsealed");
        kani::cover!(sealed_flag && !sealed_crc, "F2-sealed-one-byte");
        kani::cover!(sealed_flag && sealed_crc, "F2-sealed-full");
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn wal_header_rejects_truncation_bad_fields_and_tamper() {
        let inc = StoreIncarnation::new(kani::any());
        let rev: u64 = kani::any();
        let key: [u8; 16] = kani::any();
        let crc_unsealed: u32 = kani::any();
        let crc_sealed: u32 = kani::any();
        let crc_other: u32 = kani::any();
        kani::assume(crc_unsealed != crc_other && crc_sealed != crc_other);

        let orig = encode_wal_header_with(inc, rev, &key, |_| crc_unsealed);
        let unsealed_flags = WAL_FLAG_KEYED_FOOTERS.to_be_bytes();
        let sealed_flags = (WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED).to_be_bytes();
        let model_crc = |covered: &[u8]| -> u32 {
            if eq_header_outside_flags(covered, &orig) {
                if covered[6] == unsealed_flags[0] && covered[7] == unsealed_flags[1] {
                    return crc_unsealed;
                }
                if covered[6] == sealed_flags[0] && covered[7] == sealed_flags[1] {
                    return crc_sealed;
                }
            }
            crc_other
        };

        let mode: u8 = kani::any();
        kani::assume(mode < 3);
        match mode {
            0 => {
                let mut buf = [0u8; 45];
                buf[..44].copy_from_slice(&orig);
                buf[44] = kani::any();
                let len: usize = kani::any();
                kani::assume(len <= 45 && len != 44);
                let res = decode_wal_header_with(&buf[..len], model_crc);
                assert!(
                    matches!(res, Err(HeaderError::Corrupt)),
                    "F2c: truncated or overlong WAL header fails with Corrupt"
                );
                kani::cover!(len == 43, "F2-trunc-43");
                kani::cover!(len == 45, "F2-trailing-45");
            }
            1 => {
                let at: usize = kani::any();
                kani::assume(at < 44);
                let xor: u8 = kani::any();
                kani::assume(xor != 0);
                kani::assume(!(at == 7 && (orig[7] ^ xor) == 0x07));
                let mut damaged = orig;
                damaged[at] ^= xor;
                if at >= 40 {
                    kani::assume(damaged[40..44] != crc_sealed.to_be_bytes());
                }
                let damaged_crc =
                    u32::from_be_bytes([damaged[40], damaged[41], damaged[42], damaged[43]]);
                kani::assume(crc_other != damaged_crc);
                if at == 0 {
                    // Bad magic must always report Corrupt, never UnsupportedVersion,
                    // even when the version bytes do not match WAL_VERSION.
                    damaged[4] ^= 1;
                }
                let res = decode_wal_header_with(&damaged, model_crc);
                if at < 4 {
                    assert!(
                        matches!(res, Err(HeaderError::Corrupt)),
                        "F2d: damaged WAL magic fails with Corrupt"
                    );
                    kani::cover!(at == 3, "F2-bad-magic");
                } else if at < 6 {
                    let bad_ver = u16::from_be_bytes([damaged[4], damaged[5]]);
                    assert!(
                        matches!(res, Err(HeaderError::UnsupportedVersion(v)) if v == bad_ver),
                        "F2e: wrong WAL version fails with UnsupportedVersion"
                    );
                    kani::cover!(true, "F2-bad-version");
                } else {
                    assert!(
                        matches!(res, Err(HeaderError::Corrupt)),
                        "F2f: tampered WAL flags, metadata, key, or CRC fails with Corrupt"
                    );
                    kani::cover!(at == 7, "F2-bad-flags");
                    kani::cover!(at == 30, "F2-bad-key");
                    kani::cover!(at == 42, "F2-bad-crc");
                }
            }
            _ => {
                let mut h = orig;
                let bad_flags: u16 = kani::any();
                kani::assume(
                    bad_flags != WAL_FLAG_KEYED_FOOTERS
                        && bad_flags != (WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED),
                );
                let foreign_crc: u32 = kani::any();
                kani::assume(foreign_crc != crc_unsealed && foreign_crc != crc_sealed);
                h[6..8].copy_from_slice(&bad_flags.to_be_bytes());
                h[40..44].copy_from_slice(&foreign_crc.to_be_bytes());
                let res = decode_wal_header_with(&h, model_crc);
                assert!(
                    matches!(res, Err(HeaderError::UnsupportedVersion(WAL_VERSION))),
                    "F2g: foreign flags with non-matching CRC fail with UnsupportedVersion"
                );
                kani::cover!(true, "F2-foreign-flags");
            }
        }
    }

    // -------------------------------------------------------------------------
    // Property 3: Frame reading on arbitrary bytes (zero crypto assumptions)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(36)]
    fn read_any_bytes_is_total_and_bounded() {
        let buf: [u8; 34] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 34);
        let pos: u64 = kani::any();
        kani::assume(pos <= 1_000_000);

        let mut frame_buf = StackFrameBuf::new();
        let step = step_on_slice(
            &buf[..len],
            pos,
            &mut frame_buf,
            &|_| kani::any(),
            &|_, _| kani::any(),
        );
        match step {
            FrameStep::Whole { total_frame } => {
                let body_len = frame_buf.as_slice().len() - 4;
                assert!(
                    body_len >= 2
                        && total_frame == FRAME_OVERHEAD + body_len as u64
                        && total_frame <= len as u64,
                    "F3a: Whole frame has body_len >= 2, exact total_frame <= remaining, and bounded buffer"
                );
                kani::cover!(body_len == 2, "F3-whole-2");
                kani::cover!(body_len == 6, "F3-whole-6");
            }
            FrameStep::Tail { clean } => {
                assert!(
                    frame_buf.as_slice().is_empty(),
                    "F3b: Tail never allocates into frame_buf"
                );
                kani::cover!(clean && len == 0, "F3-empty-clean");
                kani::cover!(clean && len >= 4, "F3-zero-tail-clean");
                kani::cover!(!clean, "F3-short-dirty");
            }
            FrameStep::NotWhole { .. } => {
                assert!(
                    frame_buf.as_slice().len() <= len,
                    "F3c: NotWhole never allocates more bytes than input holds"
                );
                kani::cover!(true, "F3-not-whole");
            }
        }
    }

    // -------------------------------------------------------------------------
    // Property 4: finish_frame_with + stamp_frame_tag -> read_frame_step
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(14)]
    fn valid_frame_roundtrips_with_trailing_bytes() {
        let b: [u8; 4] = kani::any();
        let crc: u32 = kani::any();
        let tag: [u8; FOOTER_TAG_LEN] = kani::any();
        let pos: u64 = kani::any();
        kani::assume(pos >= WAL_HEADER_LEN && pos <= 1_000_000);
        let extra: usize = kani::any();
        kani::assume(extra <= 4);

        let mut encoded = Vec::with_capacity(32);
        encoded.extend_from_slice(&0u32.to_be_bytes());
        encoded.extend_from_slice(&b);
        finish_frame_with(&mut encoded, |_| crc);
        stamp_frame_tag(&mut encoded, pos, |off, len| {
            assert!(
                off == pos && len == 4,
                "F4a: stamp passes exact offset and body length"
            );
            tag
        });
        assert!(
            encoded.len() == 32,
            "F4b: encoded 4-byte frame has exact length 32"
        );

        let mut buf: [u8; 36] = kani::any();
        buf[..32].copy_from_slice(&encoded);

        let mut frame_buf = StackFrameBuf::new();
        let step = step_on_slice(
            &buf[..32 + extra],
            pos,
            &mut frame_buf,
            &|_| crc,
            &|off, len| {
                assert!(
                    off == pos && len == 4,
                    "F4c: footer tag is checked against exact frame offset and body length"
                );
                tag
            },
        );
        assert!(
            step == FrameStep::Whole { total_frame: 32 },
            "F4d: valid frame decodes exact total_frame regardless of trailing bytes"
        );
        let got = frame_buf.as_slice();
        assert!(
            got.len() == 8 && got[4] == b[0] && got[5] == b[1] && got[6] == b[2] && got[7] == b[3],
            "F4e: decoded body bytes equal original body"
        );
        kani::cover!(extra == 0, "F4-exact");
        kani::cover!(extra == 4, "F4-with-next-bytes");
    }

    // -------------------------------------------------------------------------
    // Property 5: A frame cut anywhere is never taken for a whole frame
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(36)]
    fn cut_frame_anywhere_is_never_whole() {
        let b: [u8; 4] = kani::any();
        let crc: u32 = kani::any();
        let tag: [u8; FOOTER_TAG_LEN] = kani::any();
        let pos: u64 = WAL_HEADER_LEN;
        let f: [u8; 32] = build_frame(pos, &b, crc, tag);

        let cut: usize = kani::any();
        kani::assume(cut < f.len());
        let prealloc_zeros: bool = kani::any();

        let mut buf = [0u8; 32];
        buf[..cut].copy_from_slice(&f[..cut]);
        let total = if prealloc_zeros { 32 } else { cut };
        let slice = &buf[..total];

        let crc_fn = |fb: &[u8]| -> u32 {
            if bytes_eq_fixed_8(fb, &f[..8]) {
                return crc;
            }
            if fb.len() + 4 <= total {
                let stored = u32::from_be_bytes([
                    slice[fb.len()],
                    slice[fb.len() + 1],
                    slice[fb.len() + 2],
                    slice[fb.len() + 3],
                ]);
                stored.wrapping_add(1)
            } else {
                0xDEAD_BEEF
            }
        };
        let tag_fn = |off: u64, len: u32| -> [u8; FOOTER_TAG_LEN] {
            if off == pos && len == 4 {
                return tag;
            }
            unforgeable_tag(pos, slice, off, len)
        };

        let mut frame_buf = StackFrameBuf::new();
        let step = step_on_slice(slice, pos, &mut frame_buf, &crc_fn, &tag_fn);
        assert!(
            !matches!(step, FrameStep::Whole { .. }),
            "F5a: frame cut at any byte offset is never taken for a whole frame of any length"
        );
        if cut == 0 {
            assert!(
                step == FrameStep::Tail { clean: true },
                "F5b: zero-byte cut is a clean tail"
            );
            kani::cover!(prealloc_zeros, "F5-cut-0-zeros");
        } else {
            kani::cover!(!prealloc_zeros && cut == 3, "F5-eof-in-header");
            kani::cover!(!prealloc_zeros && cut == 31, "F5-eof-in-footer");
            kani::cover!(prealloc_zeros && cut == 15, "F5-zeros-mid-frame");
        }
    }

    // -------------------------------------------------------------------------
    // Property 6: Flipping any byte of a frame prevents acceptance as whole
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(36)]
    fn tampered_frame_any_byte_is_never_whole() {
        let b: [u8; 4] = kani::any();
        let crc: u32 = kani::any();
        let tag: [u8; FOOTER_TAG_LEN] = kani::any();
        let pos: u64 = WAL_HEADER_LEN;
        let f: [u8; 32] = build_frame(pos, &b, crc, tag);

        let at: usize = kani::any();
        kani::assume(at < f.len());
        let xor: u8 = kani::any();
        kani::assume(xor != 0);

        let mut buf = f;
        buf[at] ^= xor;
        let slice = &buf[..];

        let crc_fn = |fb: &[u8]| -> u32 {
            if bytes_eq_fixed_8(fb, &f[..8]) {
                return crc;
            }
            if fb.len() + 4 <= 32 {
                let stored = u32::from_be_bytes([
                    slice[fb.len()],
                    slice[fb.len() + 1],
                    slice[fb.len() + 2],
                    slice[fb.len() + 3],
                ]);
                stored.wrapping_add(1)
            } else {
                0xDEAD_BEEF
            }
        };
        let tag_fn = |off: u64, len: u32| -> [u8; FOOTER_TAG_LEN] {
            if off == pos && len == 4 {
                return tag;
            }
            unforgeable_tag(pos, slice, off, len)
        };

        let mut frame_buf = StackFrameBuf::new();
        let step = step_on_slice(slice, pos, &mut frame_buf, &crc_fn, &tag_fn);
        assert!(
            !matches!(step, FrameStep::Whole { .. }),
            "F6a: frame with any byte flipped is never accepted as whole"
        );
        kani::cover!(at == 3, "F6-len-tamper");
        kani::cover!(at == 5, "F6-body-tamper");
        kani::cover!(at == 9, "F6-crc-tamper");
        kani::cover!(at == 13, "F6-footer-len-tamper");
        kani::cover!(at == 20, "F6-tag-tamper");
        kani::cover!(at == 30, "F6-magic-tamper");
    }

    // -------------------------------------------------------------------------
    // Property 7: Sector-straddling cut-write mask and end bound
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(6)]
    fn cut_write_span_straddling_sectors_is_exact() {
        let pos: u64 = kani::any();
        // Covers every alignment relative to SECTOR_BYTES = 512:
        // 508 (0 bytes in next sector), 509 (1 byte), 510 (2 bytes),
        // 511 (3 bytes), 512 (aligned start of next sector).
        kani::assume((SECTOR_BYTES - 4..=SECTOR_BYTES).contains(&pos));
        let orig_len: u32 = kani::any();
        kani::assume((2..=MAX_FRAME_BYTES as u32).contains(&orig_len));
        let first_lost: bool = kani::any();
        let next_lost: bool = kani::any();

        let bytes_in_first = (SECTOR_BYTES - (pos % SECTOR_BYTES)).min(4);
        let bytes_in_next = 4 - bytes_in_first;
        let mut len_bytes = orig_len.to_be_bytes();
        if first_lost {
            let mut i = 0;
            while i < bytes_in_first as usize {
                len_bytes[i] = 0;
                i += 1;
            }
        }
        if next_lost {
            let mut i = bytes_in_first as usize;
            while i < 4 {
                len_bytes[i] = 0;
                i += 1;
            }
        }
        let observed = u32::from_be_bytes(len_bytes);
        let Some((lost, end)) = cut_write_span(pos, observed, first_lost, next_lost) else {
            panic!("F7a: cut_write_span must accept any sector-loss image of a legal frame length");
        };
        assert!(
            (orig_len & !lost) == observed,
            "F7b: lost mask explains observed length from original length across sector boundary"
        );
        assert!(
            pos + FRAME_OVERHEAD + u64::from(orig_len) <= end,
            "F7c: scan_end covers the true end of the cut frame"
        );
        if !first_lost && !next_lost {
            assert!(
                lost == 0,
                "F7d: no zeroed sectors implies lost mask is zero"
            );
            let bad_len: u32 = kani::any();
            kani::assume(bad_len < 2 || bad_len > MAX_FRAME_BYTES as u32);
            assert!(
                cut_write_span(pos, bad_len, false, false).is_none(),
                "F7e: out-of-range length with non-zero sectors is refused"
            );
        }
        kani::cover!(bytes_in_next == 0 && first_lost, "F7-aligned-first-lost");
        kani::cover!(
            bytes_in_next == 2 && first_lost && !next_lost,
            "F7-straddle-first-lost"
        );
        kani::cover!(
            bytes_in_next == 2 && !first_lost && next_lost,
            "F7-straddle-next-lost"
        );
        kani::cover!(!first_lost && !next_lost, "F7-none-lost");
    }

    // -------------------------------------------------------------------------
    // Property 8: Conflicting-footer detection (length tamper & next frame)
    // -------------------------------------------------------------------------

    #[kani::proof]
    #[kani::unwind(16)]
    fn conflicting_footer_catches_length_tamper() {
        let b1: [u8; 2] = kani::any();
        let crc1: u32 = kani::any();
        let tag1: [u8; FOOTER_TAG_LEN] = kani::any();
        let pos1 = WAL_HEADER_LEN;
        let f1: [u8; 30] = build_frame(pos1, &b1, crc1, tag1);

        let byte_idx: usize = kani::any();
        kani::assume(byte_idx < 4);
        let xor: u8 = kani::any();
        kani::assume(xor != 0);

        let mut buf = f1;
        buf[byte_idx] ^= xor;
        let length = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let lost: u32 = kani::any();
        kani::assume((2u32 & !lost) != length);

        let found = window_has_conflicting_footer(
            &buf,
            pos1,
            pos1,
            pos1 + FRAME_HEADER_LEN,
            pos1 + 30,
            (length, lost),
            &|off, len| {
                if off == pos1 && len == 2 {
                    tag1
                } else {
                    kani::any()
                }
            },
        );
        assert!(
            found,
            "F8a: length mismatch against intact footer without matching lost mask conflicts"
        );
        kani::cover!(byte_idx == 3 && lost == 0, "F8-length-tamper-no-lost");
        kani::cover!(
            byte_idx == 2 && lost == 0xFFFF_0000,
            "F8-length-tamper-straddle-mask"
        );
    }

    #[kani::proof]
    #[kani::unwind(44)]
    fn conflicting_footer_catches_committed_next_frame() {
        let b1: [u8; 2] = kani::any();
        let b2: [u8; 2] = kani::any();
        let crc1: u32 = kani::any();
        let crc2: u32 = kani::any();
        let tag1: [u8; FOOTER_TAG_LEN] = kani::any();
        let tag2: [u8; FOOTER_TAG_LEN] = kani::any();

        let pos1 = WAL_HEADER_LEN;
        let f1: [u8; 30] = build_frame(pos1, &b1, crc1, tag1);
        let pos2 = pos1 + 30;
        let f2: [u8; 30] = build_frame(pos2, &b2, crc2, tag2);

        let at: usize = kani::any();
        kani::assume(at < 30);
        let xor: u8 = kani::any();
        kani::assume(xor != 0);

        let mut buf = [0u8; 60];
        buf[..30].copy_from_slice(&f1);
        buf[at] ^= xor;
        buf[30..60].copy_from_slice(&f2);

        let length = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let lost: u32 = kani::any();
        let found = window_has_conflicting_footer(
            &buf,
            pos1,
            pos1,
            pos1 + FRAME_HEADER_LEN,
            pos1 + 60,
            (length, lost),
            &|off, len| {
                if off == pos2 && len == 2 {
                    tag2
                } else {
                    kani::any()
                }
            },
        );
        assert!(
            found,
            "F8b: committed frame behind interior damage is always detected as conflicting"
        );
        kani::cover!(at == 3, "F8-interior-len-tamper");
        kani::cover!(at == 5, "F8-interior-body-tamper");
    }
}
