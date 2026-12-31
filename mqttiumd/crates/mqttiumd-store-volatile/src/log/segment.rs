//! A segment of the log, open for writing: where its frames end, and what the
//! file holds past them.

use std::fs::File;
use std::io::{ErrorKind, Result, Seek, SeekFrom, Write};

use mqttiumd_store_api::log_frame::WAL_HEADER_LEN;

use super::{FooterKey, Points, StorePoint};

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
    pub(super) fn reserve(&mut self, points: &mut Points, end: u64, most: u64) -> Result<()> {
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

    fn fill(&mut self, from: u64, end: u64) -> Result<()> {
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
    pub(super) fn write(&mut self, frame: &[u8]) -> Result<()> {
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
    pub(super) fn clean(&mut self, points: &mut Points) -> Result<()> {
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
