//! What a start reads of the logs of a store, before it writes anything, and how it
//! completes a rotation that a stop left.
use super::*;

/// The names of a store.
pub(super) struct LogPaths<'a> {
    pub(super) path: &'a Path,
    pub(super) wal_path: &'a Path,
    pub(super) next_path: &'a Path,
}

/// A segment open for writing: the log of the store.
pub(super) struct Segment {
    pub(super) file: File,
    pub(super) key: FooterKey,
    pub(super) len: u64,
    pub(super) alloc_len: u64,
}

/// A segment replayed, and nothing of it written yet.
pub(super) struct ReadSegment {
    file: File,
    key: FooterKey,
    pub(super) base_revision: u64,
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
        Ok(Segment {
            file: self.file,
            key: self.key,
            len: self.valid_len,
            alloc_len: if self.torn {
                self.valid_len
            } else {
                self.file_len
            },
        })
    }
}

/// A rotation the store left, read: `.mlog.next`, and the state it starts
/// from when the checkpoint is not there yet.
pub(super) struct ReadRotation {
    pub(super) next: ReadSegment,
    /// The segment handed over is the descriptor replayed: `.mlog.next` must
    /// name this file before the promotion's rename, and `.mlog` after it.
    next_id: Option<FileId>,
    state_at_next: Option<Box<StateView>>,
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
    let sealed_len = sealed.metadata().map_err(OpenError::WriterLock)?.len();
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
        replay_wal(&mut sealed, sealed_len, store, &old.key)?;
        if store.revision != new.base_revision {
            return Err(OpenError::Corrupt);
        }
        Some(Box::new(store.share_for_file()))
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
        state_at_next,
    }))
}

/// Completes a rotation [`read_rotation`] read. The state at `R1` is
/// checkpointed if it was not; the directory is synced (reading `R1` does not
/// prove its rename durable), `.mlog.next` is renamed over `.mlog`, and the
/// directory synced again. A crash at any step leaves a set `read_rotation`
/// accepts again.
pub(super) fn complete_rotation(
    paths: &LogPaths<'_>,
    rotation: ReadRotation,
    at: &mut StateAt,
    points: &mut Points,
) -> Result<(Segment, Vec<PublicationId>), OpenError> {
    let next_id = rotation.next_id;
    // Cut to its valid end and synced before any name changes.
    let segment = rotation.next.kept(points)?;
    let mut brought = Vec::new();
    match rotation.state_at_next {
        Some(state) => {
            points
                .pass(StorePoint::RecoveryCheckpointing)
                .map_err(OpenError::WriterLock)?;
            let on_file = at.contents == Contents::OnFile;
            let mut written = None;
            if on_file || state.changed().is_some() && points.pass(StorePoint::ChangesDue).is_ok() {
                // The name of the segment that follows is durable first.
                points.sync(StorePoint::DirectorySync, || sync_parent_dir(paths.path))?;
                written = Some(at.take_changes(&state, |point| points.pass(point)));
            }
            match written {
                Some(Ok(contents)) => brought = contents,
                Some(Err(error)) if on_file => return Err(error),
                // A file that cannot take them, held by another program for
                // one, is replaced.
                _ => {
                    let steps = [
                        StorePoint::RecoveryImageWritten,
                        StorePoint::RecoveryCheckpointRenamed,
                    ];
                    save_state_in(points, at, &state, steps)?;
                }
            }
        }
        None => {
            points
                .pass(StorePoint::RecoveryDirSync)
                .map_err(OpenError::WriterLock)?;
            sync_parent_dir(paths.path)?;
        }
    }
    points
        .pass(StorePoint::RecoveryPromoting)
        .map_err(OpenError::WriterLock)?;
    if !still_names(paths.next_path, next_id) {
        return Err(segment_replaced());
    }
    std::fs::rename(paths.next_path, paths.wal_path).map_err(OpenError::WriterLock)?;
    points
        .pass(StorePoint::RecoveryPromoted)
        .map_err(OpenError::WriterLock)?;
    // A file put at `.mlog` meanwhile would be the log by name while the
    // writes went to this descriptor: the open is refused, and the next
    // one reads what the names hold.
    if !still_names(paths.wal_path, next_id) || !names_nothing(paths.next_path) {
        return Err(segment_replaced());
    }
    sync_parent_dir(paths.wal_path)?;
    Ok((segment, brought))
}
