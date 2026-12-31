//! What a start reads of the logs of a store, before it writes anything, and how it
//! takes up a rotation that a stop left.
use super::*;

/// The names of a store.
pub(super) struct LogPaths<'a> {
    pub(super) path: &'a Path,
    pub(super) wal_path: &'a Path,
    pub(super) next_path: &'a Path,
}

/// A segment replayed, and nothing of it written yet.
pub(super) struct ReadSegment {
    file: File,
    key: FooterKey,
    base_revision: u64,
    valid_len: u64,
    file_len: u64,
    /// A torn frame follows the last whole one.
    torn: bool,
}

impl ReadSegment {
    /// Cuts the torn frame and syncs the rest. A replayed frame may be in the
    /// page cache only (its writer stopped before its sync): the log is
    /// synced before any recovered outcome is exposed, or a power loss could
    /// erase an outcome the store confirmed.
    pub(super) fn kept(self, points: &mut Points) -> Result<Segment, OpenError> {
        if self.torn {
            self.file
                .set_len(self.valid_len)
                .map_err(OpenError::WriterLock)?;
        }
        points.sync(StorePoint::LogSync, || {
            if self.torn {
                self.file.sync_all()
            } else {
                self.file.sync_data()
            }
            .map_err(OpenError::WriterLock)
        })?;
        let until = if self.torn {
            self.valid_len
        } else {
            self.file_len
        };
        let Self {
            file,
            key,
            base_revision,
            valid_len,
            ..
        } = self;
        Ok(Segment::of(file, key, base_revision, valid_len, until))
    }
}

/// A rotation the store left, read: `.mlog.next`, and the state it starts
/// from when the checkpoint is not there yet.
pub(super) struct ReadRotation {
    pub(super) next: ReadSegment,
    /// The segment handed over is the descriptor replayed: `.mlog.next` must
    /// name this file before the promotion's rename, and `.mlog` after it.
    next_id: Option<FileId>,
    /// Where the replay of the sealed `.mlog` ended, or the length of that file
    /// when the checkpoint holds it already.
    sealed_len: u64,
    state_at_next: Option<Arc<StateView>>,
}

/// What the logs of a store say after its checkpoint.
pub(super) enum LogRead {
    Rotation(ReadRotation),
    Log(ReadSegment),
    /// No log, or one behind the checkpoint (`stale`): a fresh one takes its
    /// place.
    Replaced {
        stale: bool,
    },
}

/// Replays, under the writer lease, what follows the checkpoint whose state
/// `store` holds. The whole file set is checked, and nothing is written.
pub(super) fn read_log(
    paths: &LogPaths<'_>,
    store: &mut VolatileStore,
    checkpoint_rev: u64,
    incarnation: StoreIncarnation,
) -> Result<LogRead, OpenError> {
    if let Some(rotation) = read_rotation(paths, store, checkpoint_rev, incarnation)? {
        return Ok(LogRead::Rotation(rotation));
    }
    match std::fs::symlink_metadata(paths.wal_path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.file_type().is_file() => {
            return Err(OpenError::Corrupt);
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LogRead::Replaced { stale: false });
        }
        Err(err) => return Err(OpenError::WriterLock(err)),
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths.wal_path)
        .map_err(OpenError::WriterLock)?;
    let file_len = file.metadata().map_err(OpenError::WriterLock)?.len();
    // Checked whole before anything else is read or cut: a damaged secret
    // would make every genuine footer fail. A sealed segment alone: a rotation
    // stopped before its successor was named. It is the log, as any other.
    let SegmentHeader {
        sealed: _,
        incarnation: wal_incarnation,
        base_revision,
        key,
    } = read_wal_header(&file)?;
    if wal_incarnation != incarnation || base_revision > checkpoint_rev {
        return Err(OpenError::Corrupt);
    }
    if base_revision < checkpoint_rev {
        // The crash came after the rename of the checkpoint and before that of
        // the log that follows it.
        return Ok(LogRead::Replaced { stale: true });
    }
    let (valid_len, clean_tail) = replay_wal(&mut file, file_len, store, &key)?;
    Ok(LogRead::Log(ReadSegment {
        file,
        key,
        base_revision,
        valid_len,
        file_len,
        torn: !clean_tail && valid_len < file_len,
    }))
}

/// Reads, under the writer lease, a rotation the store left: `.mlog`
/// sealed at `R0`, `.mlog.next` based at `R1 > R0`, the checkpoint `C` at
/// `<path>`. `store` holds the state of the checkpoint.
///
/// - `C == R0`: `.mlog` is replayed and must reach `R1` exactly (a torn
///   tail is cut only if the complete prefix gets there).
/// - `C == R1`: the body of `.mlog` is superseded.
///
/// `.mlog.next` is replayed too, with the rules of any log: interior damage
/// in either segment fails closed with both kept. Any other set (no or an
/// unsealed `.mlog`, a sealed `.mlog.next`, another incarnation, `R1 <= R0`,
/// `C` outside `{R0, R1}`, a name that is not a regular file) is refused as
/// `Corrupt`. `None` when there is no `.mlog.next`.
fn read_rotation(
    paths: &LogPaths<'_>,
    store: &mut VolatileStore,
    checkpoint_rev: u64,
    incarnation: StoreIncarnation,
) -> Result<Option<ReadRotation>, OpenError> {
    match named(paths.next_path).map_err(OpenError::WriterLock)? {
        Named::Missing => return Ok(None),
        Named::File(_) => {}
        Named::Other => return Err(OpenError::Corrupt),
    }
    if !matches!(
        named(paths.wal_path).map_err(OpenError::WriterLock)?,
        Named::File(_)
    ) {
        return Err(OpenError::Corrupt);
    }
    let mut sealed = File::open(paths.wal_path).map_err(OpenError::WriterLock)?;
    let mut sealed_len = sealed.metadata().map_err(OpenError::WriterLock)?.len();
    let old = read_wal_header(&sealed)?;
    let mut next = OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths.next_path)
        .map_err(OpenError::WriterLock)?;
    let next_meta = next.metadata().map_err(OpenError::WriterLock)?;
    let next_len = next_meta.len();
    let new = read_wal_header(&next)?;
    if !old.sealed
        || new.sealed
        || old.incarnation != incarnation
        || new.incarnation != incarnation
        || new.base_revision <= old.base_revision
    {
        return Err(OpenError::Corrupt);
    }
    let state_at_next = if checkpoint_rev == old.base_revision {
        sealed
            .seek(SeekFrom::Start(WAL_HEADER_LEN))
            .map_err(OpenError::WriterLock)?;
        (sealed_len, _) = replay_wal(&mut sealed, sealed_len, store, &old.key)?;
        if store.revision != new.base_revision {
            return Err(OpenError::Corrupt);
        }
        Some(Arc::new(store.share_for_file()))
    } else if checkpoint_rev == new.base_revision {
        None
    } else {
        return Err(OpenError::Corrupt);
    };
    next.seek(SeekFrom::Start(WAL_HEADER_LEN))
        .map_err(OpenError::WriterLock)?;
    let (valid_len, clean_tail) = replay_wal(&mut next, next_len, store, &new.key)?;
    Ok(Some(ReadRotation {
        next: ReadSegment {
            file: next,
            key: new.key,
            base_revision: new.base_revision,
            valid_len,
            file_len: next_len,
            torn: !clean_tail && valid_len < next_len,
        },
        next_id: file_id(&next_meta),
        sealed_len,
        state_at_next,
    }))
}

/// Takes up a rotation [`read_rotation`] read, where it stands: the store that
/// runs completes it as one it began ([`LogStore::step_rotation`]). What was read
/// is durable first, the names and the checkpoint among it. A crash at any step
/// leaves a set `read_rotation` accepts again.
pub(super) fn take_up(
    paths: &LogPaths<'_>,
    read: ReadRotation,
    points: &mut Points,
) -> Result<(Segment, Rotation), OpenError> {
    let segment = read.next.kept(points)?;
    points.sync(StorePoint::DirectorySync, || sync_parent_dir(paths.path))?;
    // A file put at `.mlog.next` meanwhile would be the log by name while the
    // writes went to this descriptor: the open is refused, and the next one
    // reads what the names hold.
    if !still_names(paths.next_path, read.next_id) {
        return Err(segment_replaced());
    }
    let rotation = Rotation {
        sealed_len: read.sealed_len,
        next_id: read.next_id,
        checkpoint: match read.state_at_next {
            Some(state) => Checkpoint::Pending {
                unsaved: Unsaved::of(state),
                retry: None,
            },
            None => Checkpoint::Installed,
        },
    };
    Ok((segment, rotation))
}

/// Whether the file holds only zeros from `from` to `file_len`.
pub(super) fn remaining_is_all_zero(
    file: &mut File,
    from: u64,
    file_len: u64,
) -> Result<bool, OpenError> {
    if from >= file_len {
        return Ok(true);
    }
    file.seek(SeekFrom::Start(from))
        .map_err(OpenError::WriterLock)?;
    let mut buf = [0u8; 16_384];
    let mut left = file_len - from;
    while left > 0 {
        let want = usize::try_from(left.min(buf.len() as u64)).unwrap_or(16_384);
        file.read_exact(&mut buf[..want])
            .map_err(OpenError::WriterLock)?;
        if buf[..want].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        left -= want as u64;
    }
    Ok(true)
}

/// Returns the byte offset strictly after the last non-zero byte in
/// `[start, end)`, or `start` if the range is all zeros.
fn last_nonzero_end(file: &mut File, start: u64, end: u64) -> Result<u64, OpenError> {
    if start >= end {
        return Ok(start);
    }
    let mut buf = [0u8; 16_384];
    let mut cursor = end;
    while cursor > start {
        let want = usize::try_from((cursor - start).min(buf.len() as u64)).unwrap_or(16_384);
        let chunk_start = cursor - want as u64;
        file.seek(SeekFrom::Start(chunk_start))
            .map_err(OpenError::WriterLock)?;
        file.read_exact(&mut buf[..want])
            .map_err(OpenError::WriterLock)?;
        if let Some(rel) = buf[..want].iter().rposition(|&b| b != 0) {
            return Ok(chunk_start + rel as u64 + 1);
        }
        cursor = chunk_start;
    }
    Ok(start)
}

/// Scans `[scan_start, scan_end)` for any self-authenticating frame footer
/// proving committed frame damage at or after `pos`:
/// - any valid footer with `computed_start > pos` proves a subsequent frame was
///   written past `pos`;
/// - a valid footer with `computed_start == pos` is that of the frame itself:
///   its `body_len` must be the `length` read there, but for the bits of a
///   `lost` sector, and nothing follows it.
fn has_conflicting_frame_footer(
    file: &mut File,
    key: &FooterKey,
    pos: u64,
    (length, lost): (u32, u32),
    scan_end: u64,
) -> Result<bool, OpenError> {
    let scan_start = pos + FRAME_HEADER_LEN;
    let last_nz = last_nonzero_end(file, scan_start, scan_end)?;
    if last_nz < scan_start.saturating_add(4) {
        return Ok(false);
    }
    let read_start = scan_start.saturating_sub(BEFORE_MAGIC as u64).max(pos);
    const CHUNK: usize = 65_536;
    const OVERLAP: usize = BEFORE_MAGIC + 4;
    let mut buf = vec![0u8; CHUNK + OVERLAP];
    let mut offset = read_start;
    while offset < last_nz {
        let want = usize::try_from((last_nz - offset).min(CHUNK as u64)).unwrap_or(CHUNK);
        let prefix = if offset > read_start { OVERLAP } else { 0 };
        let read_from = offset - prefix as u64;
        let total = prefix + want;
        file.seek(SeekFrom::Start(read_from))
            .map_err(OpenError::WriterLock)?;
        file.read_exact(&mut buf[..total])
            .map_err(OpenError::WriterLock)?;
        if window_has_conflicting_footer(
            &buf[..total],
            read_from,
            pos,
            scan_start,
            last_nz,
            (length, lost),
            &|start, body_len| key.footer_tag(start, body_len),
        ) {
            return Ok(true);
        }
        offset += want as u64;
    }
    Ok(false)
}

/// Whether the frame at `pos`, which is not whole, can be the last write, cut
/// by a power loss before its sync: nobody had an answer for it. Anything else
/// is damage, which may hide frames that were answered. A cut write has:
/// - in each sector what was written, or the zeros that were there before. The
///   length may lie on two sectors: the bits of one that is all zeros are not
///   known;
/// - only zeros past the farthest end that its length allows;
/// - no footer that proves another frame behind it, or another length.
///
/// What the sectors of the body held is not known, so some damage is taken for
/// a cut write: most of what can reach the last frame, any that leaves its
/// length and some that changes it where the footer is damaged too. And, where
/// the length lies on two sectors, one bad sector that holds the footers of the
/// last two frames. A file that ends inside a frame passes too: no cut write
/// leaves one, since the space is allocated first, but a copy that stopped
/// half-way does. One that stopped between two frames cannot be seen either.
pub(super) fn is_cut_write(
    file: &mut File,
    key: &FooterKey,
    pos: u64,
    length: u32,
    file_len: u64,
) -> Result<bool, OpenError> {
    let sector_end = (pos / SECTOR_BYTES + 1) * SECTOR_BYTES;
    let next_sector_end = sector_end + SECTOR_BYTES;
    let first_zero = remaining_is_all_zero(file, pos, sector_end.min(file_len))?;
    let next_zero = sector_end - pos < FRAME_HEADER_LEN
        && remaining_is_all_zero(file, sector_end, next_sector_end.min(file_len))?;
    let Some((lost, end)) = cut_write_span(pos, length, first_zero, next_zero) else {
        return Ok(false);
    };
    Ok(remaining_is_all_zero(file, end, file_len)?
        && !has_conflicting_frame_footer(file, key, pos, (length, lost), end.min(file_len))?)
}

fn replay_wal(
    file: &mut File,
    file_len: u64,
    store: &mut VolatileStore,
    key: &FooterKey,
) -> Result<(u64, bool), OpenError> {
    let mut pos = WAL_HEADER_LEN;
    let mut frame_buf = Vec::new();
    while pos < file_len {
        if !mqttiumd_store_api::progress::advance() {
            return Err(OpenError::Read(ReadError::Unavailable));
        }
        match read_frame_step(
            file,
            pos..file_len,
            &mut frame_buf,
            |f, buf| f.read_exact(buf).map_err(OpenError::WriterLock),
            |f, from| remaining_is_all_zero(f, from, file_len),
            &crc32c,
            &|start, body_len| key.footer_tag(start, body_len),
        ) {
            Ok(FrameStep::Tail { clean }) => return Ok((pos, clean)),
            Ok(FrameStep::NotWhole { length }) => {
                if is_cut_write(file, key, pos, length, file_len)? {
                    return Ok((pos, false));
                }
                return Err(OpenError::Corrupt);
            }
            Ok(FrameStep::Whole { total_frame }) => {
                replay_frame_body(&frame_buf[4..], store)?;
                pos += total_frame;
            }
            Err(FrameStepError::Io(err)) => return Err(err),
            Err(FrameStepError::AllocationFailed) => {
                return Err(OpenError::Read(ReadError::AllocationFailed));
            }
        }
    }
    Ok((pos, true))
}
