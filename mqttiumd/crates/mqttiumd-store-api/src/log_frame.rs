//! Pure `.mlog` write-ahead log framing shared by `mqttiumd-store-volatile::log`
//! and the Kani proof crate `mqttiumd-proof-log-frame`:
//!
//! - 44-byte segment header encoding and validation (`encode_wal_header_with`,
//!   `decode_wal_header_with`);
//! - constant-time footer tag comparison (`tags_equal`);
//! - frame finalization (`finish_frame_with`, `stamp_frame_tag`);
//! - single-frame validation (`read_frame_step`);
//! - sector-straddling cut-write bounds (`cut_write_span`) and conflicting
//!   footer scan (`window_has_conflicting_footer`).

use mqttiumd_contract::ids::StoreIncarnation;

pub const WAL_MAGIC: &[u8; 4] = b"MQLG";
/// The only version that is read or written. A log of another one is refused
/// (`HeaderError::UnsupportedVersion`) before anything is changed.
pub const WAL_VERSION: u16 = 4;
/// The header of a log:
/// `[b"MQLG"][version: u16 BE][flags: u16 BE][incarnation: u64 BE][base_revision: u64 BE]
/// [footer_key: [u8; 16]][header_crc: u32 BE]`,
/// the secret of the footers being random and drawn when the file is created,
/// and the check the CRC-32C of the 40 bytes before it. A header that fails
/// its check is refused before anything is cut.
pub const WAL_HEADER_LEN: u64 = 44;
/// The flags of a log. Any other value is refused: as damage when the check
/// says that the header had one of the two legal values when it was written,
/// as another format otherwise.
pub const WAL_FLAG_KEYED_FOOTERS: u16 = 0x0001;
/// The flag of a sealed segment: set in place on `.mlog`, and synced, before
/// `.mlog.next` is created, and never on a segment still appended to after
/// its successor exists. Two bits, so that no single flipped bit of a header
/// turns a sealed segment into one that is not, or the other way round.
pub const WAL_FLAG_SEALED: u16 = 0x0006;
pub const FOOTER_KEY_LEN: usize = 16;
pub const FRAME_HEADER_LEN: u64 = 4;
pub const FRAME_FOOTER_MAGIC: &[u8; 4] = b"MLGE";
/// The tag of a footer: HMAC-SHA-256 truncated to 96 bits.
pub const FOOTER_TAG_LEN: usize = 12;
/// Frame footer: `[body_crc: u32 BE][body_len: u32 BE][footer_tag: [u8; 12]][b"MLGE"]`.
pub const FRAME_FOOTER_LEN: u64 = 8 + FOOTER_TAG_LEN as u64 + 4;
pub const FRAME_OVERHEAD: u64 = FRAME_HEADER_LEN + FRAME_FOOTER_LEN;
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// The smallest unit a medium writes whole. A frame is written over
/// several of them and a power loss keeps any subset.
pub const SECTOR_BYTES: u64 = 512;
/// The fields a frame footer holds before its magic (`body_len` + `tag`).
pub const BEFORE_MAGIC: usize = 4 + FOOTER_TAG_LEN;

/// Whether two footer tags are equal, in a time that does not depend on
/// where they differ (an OR of XORs).
#[must_use]
pub fn tags_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    let mut i = 0;
    while i < a.len() {
        diff |= a[i] ^ b[i];
        i += 1;
    }
    std::hint::black_box(diff) == 0
}

/// Decoded fields of a validated 44-byte `.mlog` segment header.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RawSegmentHeader {
    pub sealed: bool,
    pub incarnation: StoreIncarnation,
    pub base_revision: u64,
    pub key: [u8; FOOTER_KEY_LEN],
}

/// Refusal reason for a `.mlog` segment header.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HeaderError {
    Corrupt,
    UnsupportedVersion(u16),
}

/// Encodes a 44-byte unsealed `.mlog` header using the given checksum function.
#[must_use]
pub fn encode_wal_header_with(
    incarnation: StoreIncarnation,
    base_revision: u64,
    key: &[u8; FOOTER_KEY_LEN],
    crc: impl Fn(&[u8]) -> u32,
) -> [u8; WAL_HEADER_LEN as usize] {
    let mut header = [0u8; WAL_HEADER_LEN as usize];
    header[0..4].copy_from_slice(WAL_MAGIC);
    header[4..6].copy_from_slice(&WAL_VERSION.to_be_bytes());
    header[6..8].copy_from_slice(&WAL_FLAG_KEYED_FOOTERS.to_be_bytes());
    header[8..16].copy_from_slice(&incarnation.get().to_be_bytes());
    header[16..24].copy_from_slice(&base_revision.to_be_bytes());
    header[24..40].copy_from_slice(key);
    let check = crc(&header[..40]);
    header[40..44].copy_from_slice(&check.to_be_bytes());
    header
}

/// Checks `header`, the first bytes of a log, using the given checksum function.
///
/// The check is accepted when it matches the header with either of the two
/// legal flags values (`0x0001`, `0x0007`): the seal changes the flags in
/// place and nothing else, and a check that covers only one of the two values
/// must not hide the frames of a segment. The flags as written say whether
/// the segment is sealed. With other flags, a check that matches says that
/// this format wrote the header and that its flags changed since: damage. A
/// check of their own says that another format wrote them.
pub fn decode_wal_header_with(
    header: &[u8],
    crc: impl Fn(&[u8]) -> u32,
) -> Result<RawSegmentHeader, HeaderError> {
    let field = |at: usize| Some(u16::from_be_bytes([*header.get(at)?, *header.get(at + 1)?]));
    if !header.starts_with(WAL_MAGIC) {
        return Err(HeaderError::Corrupt);
    }
    let version = field(4).ok_or(HeaderError::Corrupt)?;
    if version != WAL_VERSION {
        return Err(HeaderError::UnsupportedVersion(version));
    }
    let Ok(header) = <&[u8; WAL_HEADER_LEN as usize]>::try_from(header) else {
        return Err(HeaderError::Corrupt);
    };
    let word = |at: usize| u64::from_be_bytes(header[at..at + 8].try_into().expect("8 bytes"));
    let flags = u16::from_be_bytes([header[6], header[7]]);
    let unsealed = WAL_FLAG_KEYED_FOOTERS;
    let sealed = WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED;
    let written_with = |flags: u16| {
        let mut covered = [0u8; 40];
        covered.copy_from_slice(&header[..40]);
        covered[6..8].copy_from_slice(&flags.to_be_bytes());
        crc(&covered).to_be_bytes() == header[40..]
    };
    if !written_with(unsealed) && !written_with(sealed) {
        return Err(if flags == unsealed || flags == sealed {
            HeaderError::Corrupt
        } else {
            HeaderError::UnsupportedVersion(version)
        });
    }
    if flags != unsealed && flags != sealed {
        return Err(HeaderError::Corrupt);
    }
    let mut key = [0u8; FOOTER_KEY_LEN];
    key.copy_from_slice(&header[24..40]);
    Ok(RawSegmentHeader {
        sealed: flags == sealed,
        incarnation: StoreIncarnation::new(word(8)),
        base_revision: word(16),
        key,
    })
}

/// Finishes framing a buffer holding `[0, 0, 0, 0][body...]` by writing the
/// 4-byte big-endian `body_len` at offset 0 and appending
/// `[body_crc:4][body_len:4][tag_placeholder:12][b"MLGE"]`.
pub fn finish_frame_with(buf: &mut Vec<u8>, crc: impl Fn(&[u8]) -> u32) {
    let body_len = buf.len() - FRAME_HEADER_LEN as usize;
    let len_u32 = u32::try_from(body_len).expect("frame fits in u32");
    buf[0..4].copy_from_slice(&len_u32.to_be_bytes());
    let check = crc(buf);
    buf.extend_from_slice(&check.to_be_bytes());
    buf.extend_from_slice(&len_u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; FOOTER_TAG_LEN]);
    buf.extend_from_slice(FRAME_FOOTER_MAGIC);
}

/// Stamps the keyed footer tag into a prepared frame buffer for file offset `pos`.
pub fn stamp_frame_tag(
    buf: &mut [u8],
    pos: u64,
    tag: impl FnOnce(u64, u32) -> [u8; FOOTER_TAG_LEN],
) {
    let body_len = u32::try_from(buf.len() - FRAME_OVERHEAD as usize).expect("frame fits in u32");
    let tag_bytes = tag(pos, body_len);
    let tag_pos = buf.len() - 4 - FOOTER_TAG_LEN;
    buf[tag_pos..tag_pos + FOOTER_TAG_LEN].copy_from_slice(&tag_bytes);
}

/// Outcome of reading one frame boundary at offset `pos`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FrameStep {
    /// Clean or truncated tail shorter than a 4-byte length header, or a
    /// zero-filled preallocated tail (`length == 0` followed only by zeros).
    Tail { clean: bool },
    /// One authenticated whole frame whose `[length:4][body]` was read into
    /// `frame_buf`; caller advances `pos` by `total_frame`.
    Whole { total_frame: u64 },
    /// First non-whole frame at `pos` with declared 4-byte `length`.
    NotWhole { length: u32 },
}

/// Error while reading one frame step before footer validation.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FrameStepError<E> {
    Io(E),
    AllocationFailed,
}

/// Reusable byte buffer for reading one frame's `[length:4][body]`.
pub trait FrameBuffer {
    fn prepare(&mut self, len: usize) -> Option<&mut [u8]>;
}

impl FrameBuffer for Vec<u8> {
    fn prepare(&mut self, len: usize) -> Option<&mut [u8]> {
        self.clear();
        self.try_reserve_exact(len).ok()?;
        self.resize(len, 0);
        Some(self.as_mut_slice())
    }
}

/// Reads and authenticates at most one frame starting at `span.start` inside
/// `span` (`pos..file_len`), leaving a whole frame's `[length:4][body]` in
/// `frame_buf`.
pub fn read_frame_step<S, B: FrameBuffer, E>(
    src: &mut S,
    span: std::ops::Range<u64>,
    frame_buf: &mut B,
    mut read_exact: impl FnMut(&mut S, &mut [u8]) -> Result<(), E>,
    mut rest_is_zero: impl FnMut(&mut S, u64) -> Result<bool, E>,
    crc: &impl Fn(&[u8]) -> u32,
    tag: &impl Fn(u64, u32) -> [u8; FOOTER_TAG_LEN],
) -> Result<FrameStep, FrameStepError<E>> {
    let (pos, file_len) = (span.start, span.end);
    let remaining = file_len.saturating_sub(pos);
    if remaining < FRAME_HEADER_LEN {
        let clean = rest_is_zero(src, pos).map_err(FrameStepError::Io)?;
        return Ok(FrameStep::Tail { clean });
    }
    let mut len_bytes = [0u8; 4];
    read_exact(src, &mut len_bytes).map_err(FrameStepError::Io)?;
    let length = u32::from_be_bytes(len_bytes);
    let body_len = length as usize;
    // The zero-filled tail of the allocation.
    if length == 0 && rest_is_zero(src, pos + 4).map_err(FrameStepError::Io)? {
        return Ok(FrameStep::Tail { clean: true });
    }
    let total_frame = FRAME_OVERHEAD + u64::from(length);
    let whole = (2..=MAX_FRAME_BYTES).contains(&body_len) && total_frame <= remaining && {
        let buf = frame_buf
            .prepare(4 + body_len)
            .ok_or(FrameStepError::AllocationFailed)?;
        buf[..4].copy_from_slice(&len_bytes);
        read_exact(src, &mut buf[4..]).map_err(FrameStepError::Io)?;
        let mut footer = [0u8; FRAME_FOOTER_LEN as usize];
        read_exact(src, &mut footer).map_err(FrameStepError::Io)?;
        let want_crc = crc(buf).to_be_bytes();
        let crc_ok = footer[0] == want_crc[0]
            && footer[1] == want_crc[1]
            && footer[2] == want_crc[2]
            && footer[3] == want_crc[3];
        let len_ok = footer[4] == len_bytes[0]
            && footer[5] == len_bytes[1]
            && footer[6] == len_bytes[2]
            && footer[7] == len_bytes[3];
        let magic_ok = footer[20] == FRAME_FOOTER_MAGIC[0]
            && footer[21] == FRAME_FOOTER_MAGIC[1]
            && footer[22] == FRAME_FOOTER_MAGIC[2]
            && footer[23] == FRAME_FOOTER_MAGIC[3];
        crc_ok
            && len_ok
            && magic_ok
            && tags_equal(&footer[8..8 + FOOTER_TAG_LEN], &tag(pos, length))
    };
    if !whole {
        return Ok(FrameStep::NotWhole { length });
    }
    Ok(FrameStep::Whole { total_frame })
}

/// Given `pos`, declared `length`, and whether the sector(s) covering the
/// 4-byte length header are all zero, returns `(lost_mask, scan_end)` when a
/// cut write is still possible, or `None` when no legal frame length (`>= 2`)
/// can explain `length`.
#[must_use]
pub fn cut_write_span(
    pos: u64,
    length: u32,
    first_sector_zero: bool,
    next_sector_zero: bool,
) -> Option<(u32, u64)> {
    let sector_end = (pos / SECTOR_BYTES + 1) * SECTOR_BYTES;
    // The bits of the length that lie in the next sector.
    let in_next = (1u32 << (8 * FRAME_HEADER_LEN.saturating_sub(sector_end - pos))) - 1;
    let mut lost = 0;
    if first_sector_zero {
        lost |= !in_next;
    }
    if in_next != 0 && next_sector_zero {
        lost |= in_next;
    }
    let longest = (length | lost).min(MAX_FRAME_BYTES as u32);
    if longest < length.max(2) {
        return None;
    }
    Some((lost, pos + FRAME_OVERHEAD + u64::from(longest)))
}

/// Inspects one contiguous window `[read_from, read_from + buf.len())` for a
/// self-authenticating frame footer proving committed-frame damage at or after
/// `pos`:
/// - any valid footer with `computed_start > pos` proves a subsequent frame was
///   written past `pos`;
/// - a valid footer with `computed_start == pos` is that of the frame itself:
///   its `body_len` must match `length` outside `lost` sector bits, and nothing
///   non-zero may follow it (`frame_end_off < last_nz`).
pub fn window_has_conflicting_footer(
    buf: &[u8],
    read_from: u64,
    pos: u64,
    scan_start: u64,
    last_nz: u64,
    (length, lost): (u32, u32),
    tag: &impl Fn(u64, u32) -> [u8; FOOTER_TAG_LEN],
) -> bool {
    let mut i = BEFORE_MAGIC;
    while i + 4 <= buf.len() {
        if buf[i] == FRAME_FOOTER_MAGIC[0]
            && buf[i + 1] == FRAME_FOOTER_MAGIC[1]
            && buf[i + 2] == FRAME_FOOTER_MAGIC[2]
            && buf[i + 3] == FRAME_FOOTER_MAGIC[3]
        {
            let magic_off = read_from + i as u64;
            if magic_off >= scan_start {
                let len_at = i - BEFORE_MAGIC;
                let body_len = u32::from_be_bytes([
                    buf[len_at],
                    buf[len_at + 1],
                    buf[len_at + 2],
                    buf[len_at + 3],
                ]);
                let found_tag = &buf[i - FOOTER_TAG_LEN..i];
                if (2..=MAX_FRAME_BYTES as u32).contains(&body_len) {
                    let frame_end_off = magic_off + 4;
                    let total_frame = FRAME_OVERHEAD + u64::from(body_len);
                    if let Some(computed_start) = frame_end_off.checked_sub(total_frame)
                        && (computed_start > pos
                            || (computed_start == pos
                                && (body_len & !lost != length || frame_end_off < last_nz)))
                        && tags_equal(found_tag, &tag(computed_start, body_len))
                    {
                        return true;
                    }
                }
            }
        }
        i += 1;
    }
    false
}
