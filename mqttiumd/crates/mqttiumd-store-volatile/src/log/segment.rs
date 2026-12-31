//! A segment of the log, open for writing: where its frames end, and what the
//! file holds past them.

use std::io::{ErrorKind, Result as IoResult};

use super::*;

/// How much is written ahead of the frames at once, a quarter of a mebibyte to
/// four: a frame that ends within it syncs no length.
const LEAST_AHEAD: u64 = 256 * 1024;
const MOST_AHEAD: u64 = 4 * 1024 * 1024;

pub(super) struct Segment {
    pub(super) file: File,
    /// The keyed check of the footers of its frames.
    pub(super) key: FooterKey,
    /// Its frames follow the state at this revision.
    base_revision: u64,
    /// Where the next frame goes.
    len: u64,
    tail: Tail,
}

/// What the file holds from `len` on.
enum Tail {
    /// Zeros up to there, which are durable.
    Zeros { until: u64 },
    /// Perhaps a frame that was not committed, which could not be cut: zeros go
    /// over it before any frame, and it is cut before the segment is sealed.
    Unknown,
}

impl Segment {
    /// The segment of `file`, whose frames end at `len` and which holds zeros up
    /// to `until`.
    pub(super) fn of(file: File, key: FooterKey, base_revision: u64, len: u64, until: u64) -> Self {
        Self {
            file,
            key,
            base_revision,
            len,
            tail: Tail::Zeros { until },
        }
    }

    /// One without a frame, `file` holding its header.
    pub(super) fn fresh(file: File, key: FooterKey, base_revision: u64) -> Self {
        Self::of(file, key, base_revision, WAL_HEADER_LEN, WAL_HEADER_LEN)
    }

    pub(super) fn base_revision(&self) -> u64 {
        self.base_revision
    }

    pub(super) fn len(&self) -> u64 {
        self.len
    }

    pub(super) fn has_frames(&self) -> bool {
        self.len > WAL_HEADER_LEN
    }

    /// Whether nothing but zeros lies past the frames.
    pub(super) fn is_clean(&self) -> bool {
        matches!(self.tail, Tail::Zeros { .. })
    }

    /// Up to where the file holds what this segment wrote and zeros.
    fn known(&self) -> u64 {
        match self.tail {
            Tail::Zeros { until } => until,
            Tail::Unknown => self.len,
        }
    }

    /// Makes room for a frame that ends at `end` and for the length after it, and
    /// for those that follow while the file is under `most`.
    pub(super) fn reserve(&mut self, points: &mut Points, end: u64, most: u64) -> IoResult<()> {
        let required = end.saturating_add(4);
        let known = self.known();
        if required <= known {
            return Ok(());
        }
        let ahead = known.clamp(LEAST_AHEAD, MOST_AHEAD);
        // The file is longer than what is known of it only when a cut failed:
        // zeros go over the rest too.
        let target = required
            .max(known.saturating_add(ahead).min(most.max(required)))
            .max(self.file.metadata()?.len());
        let filled = points
            .pass(StorePoint::ZerosAhead)
            .and_then(|()| self.fill(known, target));
        let until = match filled {
            // They are for the speed of the frames that follow: this one is
            // refused only if it finds no room itself.
            Err(error) if error.kind() == ErrorKind::StorageFull && target > required => {
                self.file.set_len(known)?;
                self.fill(known, required)?;
                required
            }
            filled => filled.map(|()| target)?,
        };
        self.file.sync_all()?;
        self.tail = Tail::Zeros { until };
        Ok(())
    }

    fn fill(&mut self, from: u64, end: u64) -> IoResult<()> {
        self.file.seek(SeekFrom::Start(from))?;
        let zeros = [0u8; 65_536];
        let mut written = from;
        while written < end {
            let n = usize::try_from((end - written).min(zeros.len() as u64)).unwrap_or(65_536);
            self.file.write_all(&zeros[..n])?;
            written += n as u64;
        }
        Ok(())
    }

    /// Writes `frame` where the next one goes. It is a frame of the segment once
    /// it is synced ([`committed`](Self::committed)).
    pub(super) fn write(&mut self, frame: &[u8]) -> IoResult<()> {
        self.file.seek(SeekFrom::Start(self.len))?;
        self.file.write_all(frame)
    }

    /// The frame written is durable: the segment ends at `end`.
    pub(super) fn committed(&mut self, end: u64) {
        self.len = end;
    }

    /// Ends the segment at `len`, and cuts the file there. If the cut fails the
    /// segment ends there all the same.
    pub(super) fn end_at(&mut self, points: &mut Points, len: u64) {
        self.len = len;
        self.tail = Tail::Unknown;
        let _ = self.clean(points);
    }

    /// Cuts what lies past the frames, durably, unless they are zeros.
    pub(super) fn clean(&mut self, points: &mut Points) -> IoResult<()> {
        if self.is_clean() {
            return Ok(());
        }
        points.pass(StorePoint::FrameCut)?;
        self.file.set_len(self.len)?;
        self.file.sync_all()?;
        self.tail = Tail::Zeros { until: self.len };
        Ok(())
    }
}

/// The keyed check of the footers of one log: HMAC-SHA-256 (RFC 2104)
/// under the per-file secret, its two padded key blocks absorbed once when
/// the log is opened or created. A tag costs two SHA-256 compressions; it
/// is computed once per frame written and once per footer read at
/// recovery, never on a read of the state.
#[derive(Clone)]
pub(super) struct FooterKey {
    inner: Sha256,
    outer: Sha256,
}

impl FooterKey {
    /// `key` is at most one block (64 bytes): the log uses 16.
    pub(super) fn new(key: &[u8]) -> Self {
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for (i, byte) in key.iter().enumerate() {
            ipad[i] ^= byte;
            opad[i] ^= byte;
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        let mut outer = Sha256::new();
        outer.update(opad);
        Self { inner, outer }
    }

    pub(super) fn mac(&self, message: &[u8]) -> [u8; 32] {
        let mut inner = self.inner.clone();
        inner.update(message);
        let mut outer = self.outer.clone();
        outer.update(inner.finalize());
        outer.finalize().into()
    }

    /// Authenticates a footer against the exact file offset of its frame
    /// and its declared `body_len`. Without the secret of the file, bytes a
    /// client placed in a payload match a tag with probability 2^-96.
    pub(super) fn footer_tag(&self, frame_start: u64, body_len: u32) -> [u8; FOOTER_TAG_LEN] {
        let mut message = [0u8; 16];
        message[0..8].copy_from_slice(&frame_start.to_be_bytes());
        message[8..12].copy_from_slice(&body_len.to_be_bytes());
        message[12..16].copy_from_slice(FRAME_FOOTER_MAGIC);
        let mut tag = [0u8; FOOTER_TAG_LEN];
        tag.copy_from_slice(&self.mac(&message)[..FOOTER_TAG_LEN]);
        tag
    }
}

/// Draws the secret of a new log from the operating system.
pub(super) fn fresh_footer_key() -> Result<[u8; FOOTER_KEY_LEN], OpenError> {
    let mut key = [0u8; FOOTER_KEY_LEN];
    getrandom::fill(&mut key)
        .map_err(|_| OpenError::WriterLock(std::io::Error::other("random_unavailable")))?;
    Ok(key)
}

pub(super) fn encode_wal_header(
    incarnation: StoreIncarnation,
    base_revision: u64,
    key: &[u8; FOOTER_KEY_LEN],
) -> [u8; WAL_HEADER_LEN as usize] {
    encode_wal_header_with(incarnation, base_revision, key, crc32c)
}

/// What the header of a segment says.
pub(super) struct SegmentHeader {
    pub(super) sealed: bool,
    pub(super) incarnation: StoreIncarnation,
    pub(super) base_revision: u64,
    pub(super) key: FooterKey,
}

pub(super) fn decode_wal_header(header: &[u8]) -> Result<SegmentHeader, OpenError> {
    let raw = decode_wal_header_with(header, crc32c).map_err(|err| match err {
        HeaderError::Corrupt => OpenError::Corrupt,
        HeaderError::UnsupportedVersion(v) => OpenError::UnsupportedLogFormat(v),
    })?;
    Ok(SegmentHeader {
        sealed: raw.sealed,
        incarnation: raw.incarnation,
        base_revision: raw.base_revision,
        key: FooterKey::new(&raw.key),
    })
}

/// Reads and checks the header of the segment `file`, and leaves it
/// positioned at its first frame.
pub(super) fn read_wal_header(mut file: &File) -> Result<SegmentHeader, OpenError> {
    let mut header = Vec::with_capacity(WAL_HEADER_LEN as usize);
    file.seek(SeekFrom::Start(0))
        .and_then(|_| file.take(WAL_HEADER_LEN).read_to_end(&mut header))
        .map_err(OpenError::WriterLock)?;
    decode_wal_header(&header)
}

/// Sets the sealed flag in the header of the segment `file`, in place, and
/// syncs it. It writes one byte, the low byte of the flags (`0x01` to
/// `0x07`), and leaves the check as it was, computed with the flags before
/// the seal: a write no medium can tear, so after a power loss the header
/// is either the one before or the sealed one, and the reader accepts both
/// (`decode_wal_header`). Nothing else of the segment changes.
pub(super) fn seal_segment(mut file: &File) -> std::io::Result<()> {
    // Only a header this binary reads is sealed: the byte written must
    // leave a valid header whichever of the two it is.
    if read_wal_header(file).is_err() {
        return Err(std::io::Error::other("log_header_unreadable"));
    }
    let [_, low] = (WAL_FLAG_KEYED_FOOTERS | WAL_FLAG_SEALED).to_be_bytes();
    file.seek(SeekFrom::Start(7))?;
    file.write_all(&[low])?;
    file.sync_data()
}

pub(super) fn write_fresh_wal_atomic(
    points: &mut Points,
    temp_dir: &Path,
    wal_path: &Path,
    incarnation: StoreIncarnation,
    base_revision: u64,
) -> Result<Segment, OpenError> {
    let key = fresh_footer_key()?;
    let tmp = wal_temp_path(temp_dir);
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    // The log holds the secret of its footers: owner-only whatever the
    // umask, secured or not (review 2, B1). A reader of the secret could
    // forge a footer through a client payload.
    #[cfg(unix)]
    opts.mode(0o600);
    let mut file = opts.open(&tmp).map_err(OpenError::WriterLock)?;
    #[cfg(unix)]
    if let Err(err) = file.set_permissions(Permissions::from_mode(0o600)) {
        drop(file);
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    let header = encode_wal_header(incarnation, base_revision, &key);
    let id = match file
        .write_all(&header)
        .and_then(|()| file.sync_all())
        .and_then(|()| descriptor_id(&file))
    {
        Ok(id) => id,
        Err(err) => {
            drop(file);
            let _ = remove_file(&tmp);
            return Err(OpenError::WriterLock(err));
        }
    };
    // The synced descriptor is the log: never reopened by name. Its
    // temporary name must name its file just before the rename, and
    // `.mlog` just after, or frames could go to a file `.mlog` does not
    // name (see `rename_pinned`).
    if !still_names(&tmp, id) {
        return Err(segment_replaced());
    }
    if let Err(err) = std::fs::rename(&tmp, wal_path) {
        let _ = remove_file(&tmp);
        return Err(OpenError::WriterLock(err));
    }
    let _ = points.pass(StorePoint::FreshLogRenamed);
    if !still_names(wal_path, id) {
        return Err(segment_replaced());
    }
    sync_parent_dir(wal_path)?;
    Ok(Segment::fresh(file, FooterKey::new(&key), base_revision))
}
