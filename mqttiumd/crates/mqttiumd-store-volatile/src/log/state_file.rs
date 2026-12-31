//! The file of a store, `<path>`: its state at a revision, written as the changes
//! since the last one or as an image of the whole.
use super::*;

/// The file of a store, which its checkpoints are written into.
#[derive(Clone)]
pub(super) struct StateAt {
    pub(super) path: PathBuf,
    /// The file that `path` names.
    pub(super) id: Option<FileId>,
    pub(super) temp_dir: PathBuf,
    pub(super) policy: Option<Arc<StoragePolicy>>,
    /// Shared with the checkpoint worker, which holds it until it exits.
    pub(super) lease: Arc<WriterLease>,
    /// Those it has written stay in memory, or are read from it.
    pub(super) contents: Contents,
}

impl StateAt {
    /// The writer reads the file while the worker writes it, if the contents
    /// are there alone.
    pub(super) const fn journal(&self) -> Journal {
        match self.contents {
            Contents::InMemory => Journal::Rollback,
            Contents::OnFile => Journal::WriteAhead,
        }
    }

    /// The image of `state`, written in the temporary directory of the store.
    /// A state that no opening would accept is not written.
    pub(super) fn image(&self, state: &StateView) -> Result<PreparedImage, OpenError> {
        state.check().map_err(OpenError::Read)?;
        // An attempt to change the file it replaces may have ended in the middle.
        if names(&self.path, self.id) {
            undo_left_changes(&self.path, &self.lease)?;
        }
        let policy = self.policy.as_deref();
        prepare_state_image_in(
            &self.temp_dir,
            &self.path,
            &state.all(),
            policy,
            &self.lease,
        )
    }

    /// Writes `state` for its file: its changes into it when they are `due`, or
    /// an image of the whole.
    pub(super) fn write(
        &self,
        state: &StateView,
        due: bool,
        at: impl FnMut(StorePoint) -> std::io::Result<()>,
    ) -> ImageResult {
        if due {
            let taken = self.take_changes(state, at);
            // The file has contents that an image would lack.
            if taken.is_ok() || self.contents == Contents::OnFile {
                return taken.map(Written::Changes);
            }
        }
        self.image(state).map(Written::Image)
    }

    /// Commits into the file what it lacks of `state`, durably: the messages
    /// that may leave the memory then. After an error the file holds the state
    /// it had or this one, and an image of this one may replace it.
    fn take_changes(
        &self,
        state: &StateView,
        mut at: impl FnMut(StorePoint) -> std::io::Result<()>,
    ) -> Result<Vec<PublicationId>, OpenError> {
        state.check().map_err(OpenError::Read)?;
        let changed = state.lacking().ok_or(OpenError::Corrupt)?;
        debug_assert!(state.walks_every_change(), "a change in no part that did");
        let policy = self.policy.as_deref();
        let mut file = StateFile::open(&self.path, policy, &self.lease, self.journal())?;
        if !names(&self.path, self.id) {
            return Err(state_replaced());
        }
        at(StorePoint::ChangesOpened).map_err(OpenError::WriterLock)?;
        // An attempt reported failed may have committed them.
        let held = file.revision()?;
        if held == changed.since() || held != changed.meta().revision {
            let written = file.write(&changed)?;
            #[cfg(feature = "log-write-points")]
            written.flush()?;
            at(StorePoint::ChangesWritten).map_err(OpenError::WriterLock)?;
            written.commit()?;
        }
        at(StorePoint::ChangesCommitted).map_err(OpenError::WriterLock)?;
        file.settle()?;
        // What it holds is durable: the log may be emptied the next time.
        let _ = file.empty_log();
        Ok(match self.contents {
            Contents::InMemory => Vec::new(),
            Contents::OnFile => state.brought(),
        })
    }
}

pub(super) fn state_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("checkpoint_replaced"))
}

/// Saves `state` at `path` as `save_state_atomic` does, its image written
/// in the temporary directory of the store: one that cannot be written (no
/// space, a read-only medium) names the file that failed.
pub(super) fn save_state_in(
    points: &mut Points,
    at: &mut StateAt,
    state: &StateView,
) -> Result<(), OpenError> {
    let image = at.image(state)?;
    let ready = points
        .pass(StorePoint::StateWritten)
        .map_err(OpenError::WriterLock)
        .and_then(|()| remove_state_sidecars(&at.path, &at.lease));
    if let Err(error) = ready {
        let _ = remove_file(&image.path);
        return Err(error);
    }
    at.id = rename_pinned(points, &image, &at.path)?;
    (points.pass(StorePoint::StateRenamed)).map_err(OpenError::WriterLock)?;
    sync_parent_dir(&at.path)
}

/// What a worker wrote.
pub(super) enum Written {
    /// The changes, into `<path>` itself, with these contents.
    Changes(Vec<PublicationId>),
    /// The synced image of the whole state, to install.
    Image(PreparedImage),
}

/// What the worker publishes once its image is written, or failed.
pub(super) type ImageResult = Result<Written, OpenError>;
