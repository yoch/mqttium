//! The checkpoints of the log: the rotation that a full log starts, its steps, and
//! the repair of a log that a name no longer leads to.
use super::*;

/// What the log does beside taking frames, one thing at a time.
pub(super) enum Stage {
    /// Nothing, until its segment has this length: a rotation starts then.
    Appending { until: u64 },
    /// The frames go to the segment that follows the one being checkpointed.
    Rotating(Rotation),
    /// No frame is taken before the repair is made.
    Repairing(Repair),
}

impl Stage {
    pub(super) fn rotation(&self) -> Option<&Rotation> {
        match self {
            Self::Rotating(rotation) => Some(rotation),
            Self::Appending { .. } | Self::Repairing(_) => None,
        }
    }

    /// Where the checkpoint of a rotation stands.
    pub(super) fn checkpoint(&self) -> Option<&Checkpoint> {
        self.rotation().map(|rotation| &rotation.checkpoint)
    }

    /// The frames that wait at the cap for a state to be saved, where there is one.
    pub(super) fn refused(&mut self) -> Option<&mut Refused> {
        let Self::Rotating(rotation) = self else {
            return None;
        };
        match &mut rotation.checkpoint {
            Checkpoint::Pending { unsaved, .. } | Checkpoint::Writing { unsaved, .. } => {
                Some(&mut unsaved.refused)
            }
            Checkpoint::Installed => None,
        }
    }

    pub(super) fn is_repair(&self) -> bool {
        matches!(self, Self::Repairing(_))
    }
}

/// A rotation in progress: `.mlog` is sealed at its base `R0` and ends at
/// `R1`, every new frame goes to `.mlog.next`, based at `R1`. It ends when
/// `.mlog.next` is renamed over `.mlog`, once `<path>` holds the
/// checkpoint at `R1` and its directory entry is durable.
pub(super) struct Rotation {
    /// The length of the sealed `.mlog`.
    pub(super) sealed_len: u64,
    /// The identity of `.mlog.next`, the file now appended to.
    pub(super) next_id: Option<FileId>,
    pub(super) checkpoint: Checkpoint,
}

impl Rotation {
    /// A worker writes the state that was pending.
    fn starts(&mut self, worker: JoinHandle<()>, done: ImageDone) {
        self.checkpoint = match std::mem::replace(&mut self.checkpoint, Checkpoint::Installed) {
            Checkpoint::Pending { unsaved, .. } => Checkpoint::Writing {
                unsaved,
                worker,
                done,
            },
            other => other,
        };
    }

    /// The worker sent its result: the checkpoint is installed, unless the caller
    /// has the state written again.
    fn ends(&mut self) -> Option<(Unsaved, JoinHandle<()>)> {
        match std::mem::replace(&mut self.checkpoint, Checkpoint::Installed) {
            Checkpoint::Writing {
                unsaved, worker, ..
            } => Some((unsaved, worker)),
            other => {
                self.checkpoint = other;
                None
            }
        }
    }
}

pub(super) enum Checkpoint {
    /// Attempted at once, or again when the attempt that failed says.
    Pending {
        unsaved: Unsaved,
        retry: Option<Retry>,
    },
    /// The worker writes the state: what changed into `<path>`, or an image
    /// of the whole under a temporary name.
    Writing {
        unsaved: Unsaved,
        worker: JoinHandle<()>,
        /// The worker's result, sent before its thread ends; disconnected
        /// without a result if it panicked. The writer reads the result
        /// here and never joins the thread on the request path.
        done: ImageDone,
    },
    /// `<path>` names the checkpoint at `R1`.
    Installed,
}

/// The state at `R1`, until `<path>` has it.
pub(super) struct Unsaved {
    pub(super) state: Arc<StateView>,
    /// The frames that wait for it at the cap.
    pub(super) refused: Refused,
}

impl Unsaved {
    pub(super) fn of(state: Arc<StateView>) -> Self {
        Self {
            state,
            refused: Refused::None,
        }
    }
}

/// When a checkpoint that failed is attempted again: once the log reaches `at`
/// bytes in all, and after a time.
#[derive(Clone, Copy)]
pub(super) struct Retry {
    pub(super) at: u64,
    pub(super) after: Instant,
}

/// The end of the worker's image, and what the image completed so far.
pub(super) struct ImageDone {
    pub(super) result: mpsc::Receiver<ImageResult>,
    steps: Progress,
    /// Tells the worker to give up at its next step.
    stop: Arc<AtomicBool>,
}

impl ImageDone {
    /// The worker's result, however long its image takes. Whoever watches
    /// this thread (a start, the end of the broker) sees the image advance, and
    /// ends it by telling this thread to give up.
    fn wait(&self) -> Result<ImageResult, mpsc::RecvError> {
        use mpsc::{RecvError, RecvTimeoutError};
        let mut steps = self.steps.steps();
        loop {
            match self.result.recv_timeout(Duration::from_millis(100)) {
                Ok(result) => return Ok(result),
                Err(RecvTimeoutError::Disconnected) => return Err(RecvError),
                Err(RecvTimeoutError::Timeout) => {}
            }
            if self.steps.steps() != steps {
                steps = self.steps.steps();
                if !mqttiumd_store_api::progress::advance() {
                    self.stop.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}

/// What a log takes before its next frame when its name no longer refers to
/// the file appended to, and at an explicit checkpoint: the whole state
/// checkpointed at the current revision, then a fresh log rooted there. No
/// frame is written meanwhile, so the revision stays put.
pub(super) enum Repair {
    /// After an attempt that failed: the state that it was to write, and when
    /// it is made again.
    Checkpoint {
        state: Option<Box<StateView>>,
        retry_after: Option<Instant>,
    },
    Log,
}

impl Repair {
    pub(super) const WHOLE: Self = Self::Checkpoint {
        state: None,
        retry_after: None,
    };
}

/// A started image worker, and what its end is known by.
type ImageWorker = (JoinHandle<()>, ImageDone);

/// How far a rotation may be advanced, and whether it may wait.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Advance {
    /// After a committed write: a failed attempt is made again only once it
    /// is due; a worker still writing is left to it.
    Background,
    /// A frame at the cap of `.mlog.next`: a failed attempt is made again
    /// now (its pacing was checked by the caller), a finished image is
    /// installed and `.mlog.next` promoted; a worker still writing is left
    /// to it. Nothing waits on the worker: this is the request path.
    AtCap,
    /// The explicit checkpoint: every step now, the worker joined.
    Join,
}

/// How the installation of a checkpoint image ended.
enum Install {
    /// `<path>` names the image; `synced` when its directory entry was
    /// made durable.
    Installed { synced: bool },
    /// `<path>` was not replaced and the image was removed.
    NotInstalled(OpenError),
    /// Neither name is what this store left: nothing is touched again.
    Unexplained,
}

/// A segment created under the name `.mlog.next`.
struct NextSegment {
    pub(super) segment: Segment,
    pub(super) id: Option<FileId>,
    /// Whether the directory entry of the name was made durable.
    synced: bool,
}

enum NextFailure {
    /// `.mlog.next` was not created: the store appends to `.mlog` still.
    NotNamed(OpenError),
    /// `.mlog.next` names something else than the file written.
    Unexplained,
}

impl LogStore {
    /// Completes what the log has in progress, a rotation or a repair, and makes
    /// its names durable.
    pub(super) fn settle_log(&mut self) -> Result<(), OpenError> {
        if self.is_stalled() {
            return Err(OpenError::Corrupt);
        }
        loop {
            match self.stage {
                Stage::Appending { .. } => return self.settle_names(),
                // To its end, or an error.
                Stage::Rotating(_) => self.advance_rotation(Advance::Join)?,
                Stage::Repairing(_) => self.repair_now()?,
            }
        }
    }

    /// Rotates now, as a log that reached its threshold does, and waits for
    /// the checkpoint.
    #[cfg(feature = "log-write-points")]
    pub fn rotate(&mut self) -> Result<(), OpenError> {
        self.settle_log()?;
        self.start_rotation()?;
        self.advance_rotation(Advance::Join)
    }

    pub(super) fn clean_log(&mut self) -> Result<(), OpenError> {
        self.log
            .clean(&mut self.points)
            .map_err(OpenError::WriterLock)
    }

    /// Without a rotation nothing of the store is at `.mlog.next`: a file
    /// there is someone else's, and no open takes it beside the log.
    pub(super) fn next_name_is_free(&mut self) -> Result<(), OpenError> {
        match named(&self.next_path).map_err(OpenError::WriterLock)? {
            Named::Missing => Ok(()),
            Named::File(_) | Named::Other => Err(self.stall()),
        }
    }

    /// Syncs the directory of the store if a failed sync left it due.
    fn settle_directory(&mut self) -> Result<(), OpenError> {
        if !self.dir_sync_due {
            return Ok(());
        }
        let wal_path = &self.wal_path;
        if let Err(error) = self
            .points
            .sync(StorePoint::DirectorySync, || sync_parent_dir(wal_path))
        {
            self.failed(&error);
            return Err(error);
        }
        self.dir_sync_due = false;
        Ok(())
    }

    /// The same outside a rotation or a repair: a sync that was due is then the
    /// last step of the checkpoint they made.
    pub(super) fn settle_names(&mut self) -> Result<(), OpenError> {
        let due = self.dir_sync_due;
        self.settle_directory()?;
        if due && matches!(self.stage, Stage::Appending { .. }) {
            self.health.checkpoint_made();
        }
        Ok(())
    }

    pub(super) fn failed(&mut self, error: &OpenError) {
        self.health.failed(error.read_error().code());
    }

    /// Starts a rotation at the current revision `R1`: seals `.mlog`,
    /// creates `.mlog.next` based at `R1` and appends to it from now on.
    /// The state at `R1` is kept for its checkpoint. Does nothing when no
    /// write moved the revision past the base of the log (`R1 > R0` is
    /// what recovery requires).
    fn start_rotation(&mut self) -> Result<(), OpenError> {
        debug_assert!(matches!(self.stage, Stage::Appending { .. }));
        if self.store.revision <= self.log.base_revision() {
            return Ok(());
        }
        self.settle_names()?;
        let own = self
            .points
            .pass(StorePoint::Identifying)
            .ok()
            .and_then(|()| self.log.file.metadata().ok())
            .as_ref()
            .and_then(file_id);
        if !names(&self.wal_path, own) {
            // The name of the log no longer refers to the file appended
            // to: what it holds is checkpointed whole, then a fresh log.
            self.stage = Stage::Repairing(Repair::WHOLE);
            return self.repair_now();
        }
        self.next_name_is_free()?;
        // The sealed segment must end at `R1` for recovery: a frame that was
        // not committed and that a failed cut left past the end is cut
        // first, durably, or the rotation is refused.
        self.clean_log()?;
        self.points
            .pass(StorePoint::Sealing)
            .map_err(OpenError::WriterLock)?;
        // A failed seal leaves either header, both valid: the log stays
        // the one appended to.
        seal_segment(&self.log.file).map_err(OpenError::WriterLock)?;
        let next_base = self.store.revision;
        let next = match self.create_next_segment(self.store.ledger.incarnation(), next_base) {
            Ok(next) => next,
            Err(NextFailure::NotNamed(error)) => return Err(error),
            Err(NextFailure::Unexplained) => return Err(self.stall()),
        };
        // From here every frame goes to `.mlog.next`: `.mlog` must reach
        // `R1` exactly for recovery, so nothing is appended to it again.
        self.dir_sync_due |= !next.synced;
        let sealed_len = self.log.len();
        self.log = next.segment;
        self.stage = Stage::Rotating(Rotation {
            sealed_len,
            next_id: next.id,
            checkpoint: Checkpoint::Pending {
                unsaved: Unsaved::of(Arc::new(self.store.share_for_file())),
                retry: None,
            },
        });
        Ok(())
    }

    /// Creates `.mlog.next` based at `base_revision`: header synced under a
    /// temporary name, renamed into place, directory synced. The file is
    /// kept open: it is never reopened by name. An error of the rename is
    /// reconciled by identity: it is no proof that the rename did not
    /// happen.
    fn create_next_segment(
        &mut self,
        incarnation: StoreIncarnation,
        base_revision: u64,
    ) -> Result<NextSegment, NextFailure> {
        let key = fresh_footer_key().map_err(NextFailure::NotNamed)?;
        let tmp = wal_temp_path(&self.at.temp_dir);
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        opts.mode(0o600);
        let mut file = opts
            .open(&tmp)
            .map_err(|e| NextFailure::NotNamed(OpenError::WriterLock(e)))?;
        let header = encode_wal_header(incarnation, base_revision, &key);
        let written = {
            #[cfg(unix)]
            let secured = file.set_permissions(Permissions::from_mode(0o600));
            #[cfg(not(unix))]
            let secured = Ok(());
            secured
                .and_then(|()| file.write_all(&header))
                .and_then(|()| file.sync_all())
        }
        .and_then(|()| self.points.pass(StorePoint::NextWritten));
        let (written, id) = match written.and_then(|()| descriptor_id(&file)) {
            Ok(id) => (Ok(()), id),
            Err(error) => (Err(error), None),
        };
        if let Err(error) = written {
            drop(file);
            let _ = remove_file(&tmp);
            return Err(NextFailure::NotNamed(OpenError::WriterLock(error)));
        }
        // The temporary name must name the file written, and `.mlog.next`
        // nothing: a file there is someone else's and is not replaced.
        if !still_names(&tmp, id) {
            return Err(NextFailure::Unexplained);
        }
        let renamed = rename_no_replace(&tmp, &self.next_path)
            .and_then(|()| self.points.pass(StorePoint::NextRenamed));
        // Reconciled by the identity of the descriptor kept, whatever the
        // rename reported: frames appended to a file `.mlog.next` does not
        // name would lie where no name leads, and a crash would lose them.
        match renamed {
            // The rename took effect.
            _ if names(&self.next_path, id) => {}
            Err(error) if names_nothing(&self.next_path) && names(&tmp, id) => {
                drop(file);
                let _ = remove_file(&tmp);
                return Err(NextFailure::NotNamed(OpenError::WriterLock(error)));
            }
            _ => return Err(NextFailure::Unexplained),
        }
        let synced = self.points.pass(StorePoint::NextDirSync).is_ok()
            && sync_parent_dir(&self.next_path).is_ok();
        Ok(NextSegment {
            segment: Segment::fresh(file, FooterKey::new(&key), base_revision),
            id,
            synced,
        })
    }

    /// Renames the synced image over `<path>` and syncs the directory.
    /// The image is the file of the descriptor it was synced through
    /// (`image_id`), never what its name holds: its name must name that
    /// file just before the rename and `<path>` must name it after, or
    /// nothing more is done (see `rename_pinned` for why the check is made
    /// around the rename). An error of the rename is reconciled by that
    /// identity.
    fn install_image(&mut self, image: &PreparedImage) -> Install {
        let tmp = image.path.as_path();
        // Without the identity nothing below can be checked: not installed,
        // a failed attempt, both segments kept.
        let id = match image_id(&mut self.points, image) {
            Ok(id) => id,
            Err(error) => {
                let _ = remove_file(tmp);
                return Install::NotInstalled(OpenError::WriterLock(error));
            }
        };
        if !still_names(tmp, id) {
            return Install::Unexplained;
        }
        let prepared = remove_state_sidecars(&self.at.path, &self.at.lease).and_then(|()| {
            self.points
                .pass(StorePoint::ImageWritten)
                .map_err(OpenError::WriterLock)
        });
        if let Err(error) = prepared {
            let _ = remove_file(tmp);
            return Install::NotInstalled(error);
        }
        let _ = self.points.pass(StorePoint::CheckpointRenaming);
        if !still_names(tmp, id) {
            // Replaced or removed since it was synced: not installed.
            return Install::Unexplained;
        }
        let renamed = std::fs::rename(tmp, &self.at.path)
            .and_then(|()| self.points.pass(StorePoint::CheckpointRenamed));
        match renamed {
            Ok(()) if still_names(&self.at.path, id) => {}
            // Reported failed, it took effect.
            Err(_) if names(&self.at.path, id) => {}
            Err(error) if names(tmp, id) => {
                let _ = remove_file(tmp);
                return Install::NotInstalled(OpenError::WriterLock(error));
            }
            _ => return Install::Unexplained,
        }
        self.at.id = id;
        let synced = self.points.pass(StorePoint::CheckpointDirSync).is_ok()
            && sync_parent_dir(&self.at.path).is_ok();
        Install::Installed { synced }
    }

    /// Writes and installs a checkpoint of `state` at `<path>`, on this thread.
    fn save(&mut self, state: &StateView) -> Result<(), OpenError> {
        let changes_due = self.changes_due(state)?;
        let points = &mut self.points;
        let written = self
            .at
            .write(state, changes_due, |point| points.pass(point))?;
        self.installed(written)
    }

    /// Whether `<path>` is to take the changes of `state`. The names that such
    /// a checkpoint relies on are durable before it is.
    fn changes_due(&mut self, state: &StateView) -> Result<bool, OpenError> {
        let due = self.at.contents == Contents::OnFile
            || state.changed().is_some()
                && names(&self.at.path, self.at.id)
                && self.points.pass(StorePoint::ChangesDue).is_ok();
        if due {
            self.settle_directory()?;
        }
        Ok(due)
    }

    /// What was written is the checkpoint: an image takes its name.
    fn installed(&mut self, written: Written) -> Result<(), OpenError> {
        match written {
            Written::Image(image) => self.install_prepared(&image),
            Written::Changes(brought) if names(&self.at.path, self.at.id) => {
                self.stats.changes += 1;
                self.store.file_holds(brought);
                Ok(())
            }
            Written::Changes(_) => Err(state_replaced()),
        }
    }

    /// Starts the worker that writes `state`: its changes into `<path>`, or an
    /// image where that file cannot take them, held by a reader for one, or
    /// where they are more to write, unless the contents are in that file alone.
    /// It holds a share of the lease until it ends; it renames nothing.
    fn spawn_image(&mut self, state: &Arc<StateView>) -> Result<ImageWorker, OpenError> {
        let changes_due = self.changes_due(state)?;
        let at = self.at.clone();
        #[cfg(feature = "log-write-points")]
        let changes = self.changes_gate.clone();
        #[cfg(feature = "log-write-points")]
        let gate = self.image_gate.clone();
        #[cfg(feature = "log-write-points")]
        let teardown = self.teardown_gate.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let steps = Progress::until(Arc::clone(&stop));
        let watched = steps.clone();
        let image = move |state: &StateView| {
            watched.watch(|| {
                #[cfg(feature = "log-write-points")]
                if let Some(gate) = gate {
                    gate();
                }
                let pass = |point| {
                    #[cfg(feature = "log-write-points")]
                    if let Some(changes) = &changes {
                        return changes(point);
                    }
                    let _ = point;
                    Ok(())
                };
                at.write(state, changes_due, pass)
            })
        };
        let after = move |unsent: Option<ImageResult>| {
            if let Some(Ok(Written::Image(image))) = unsent {
                // The store is gone: its image is not installed.
                let _ = remove_file(&image.path);
            }
            #[cfg(feature = "log-write-points")]
            if let Some(teardown) = teardown {
                teardown();
            }
        };
        let (worker, result) =
            handover::start(state, image, after).map_err(OpenError::WriterLock)?;
        let done = ImageDone {
            result,
            steps,
            stop,
        };
        Ok((worker, done))
    }

    /// Installs the synced image `tmp` at `<path>`, or removes it.
    pub(super) fn install_prepared(&mut self, image: &PreparedImage) -> Result<(), OpenError> {
        // The names the checkpoint relies on are durable before it is.
        if let Err(error) = self.settle_directory() {
            let _ = remove_file(&image.path);
            return Err(error);
        }
        match self.install_image(image) {
            Install::Installed { synced } => {
                self.dir_sync_due |= !synced;
                Ok(())
            }
            Install::NotInstalled(error) => Err(error),
            Install::Unexplained => Err(self.stall()),
        }
    }

    /// Advances a rotation in progress: starts the worker of its image when
    /// due, installs the image once the worker finished, then promotes
    /// `.mlog.next`. Only `Advance::Join` (the explicit checkpoint) waits
    /// for the worker; otherwise nothing here waits.
    pub(super) fn advance_rotation(&mut self, mode: Advance) -> Result<(), OpenError> {
        // Attempts made at the cap commit nothing: the threads of ended
        // workers are released here too, not only after a commit.
        self.reap_workers();
        let total = self.wal_len();
        let after = Stage::Appending {
            until: self.checkpoint_bytes,
        };
        let mut rotation = match std::mem::replace(&mut self.stage, after) {
            Stage::Rotating(rotation) => rotation,
            other => {
                self.stage = other;
                return Ok(());
            }
        };
        // A panic in a step puts the rotation back before it unwinds, so
        // that `Drop` still joins a worker that is writing its image.
        let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.step_rotation(&mut rotation, total, mode)
        }));
        let step = match step {
            Ok(step) => step,
            Err(panic) => {
                self.stage = Stage::Rotating(rotation);
                std::panic::resume_unwind(panic);
            }
        };
        if !matches!(step, Ok(true)) {
            self.stage = Stage::Rotating(rotation);
        }
        step.map(|_| ())
    }

    /// `Ok(true)` once `.mlog.next` is the log, or a repair is to make another.
    fn step_rotation(
        &mut self,
        rotation: &mut Rotation,
        total: u64,
        mode: Advance,
    ) -> Result<bool, OpenError> {
        loop {
            match &mut rotation.checkpoint {
                Checkpoint::Pending { unsaved, retry } => {
                    let paused =
                        retry.is_some_and(|retry| total < retry.at && Instant::now() < retry.after);
                    if mode == Advance::Background && paused {
                        return Ok(false);
                    }
                    match self.spawn_image(&unsaved.state) {
                        Ok((worker, done)) => {
                            rotation.starts(worker, done);
                            let _ = self.points.pass(StorePoint::WorkerStarted);
                        }
                        Err(error) => {
                            *retry = Some(self.retry(rotation.sealed_len, total));
                            self.checkpoint_failed(&error);
                            return Err(error);
                        }
                    }
                }
                Checkpoint::Writing { done, .. } => {
                    // The worker's result, read where it is published: at
                    // once after a commit, at most `CAP_WORKER_WAIT` at the
                    // cap, as long as it takes for the explicit checkpoint.
                    // The thread itself is never joined here: it may still
                    // be tearing down after its result was sent.
                    use mpsc::{RecvTimeoutError, TryRecvError};
                    let published = match mode {
                        Advance::Background => match done.result.try_recv() {
                            Ok(result) => Some(Ok(result)),
                            Err(TryRecvError::Empty) => None,
                            Err(TryRecvError::Disconnected) => Some(Err(())),
                        },
                        Advance::AtCap => {
                            let wait = CAP_WORKER_WAIT;
                            #[cfg(feature = "log-write-points")]
                            {
                                self.cap_wait_asked = Some(wait);
                            }
                            match done.result.recv_timeout(wait) {
                                Ok(result) => Some(Ok(result)),
                                Err(RecvTimeoutError::Timeout) => None,
                                Err(RecvTimeoutError::Disconnected) => Some(Err(())),
                            }
                        }
                        Advance::Join => Some(done.wait().map_err(|_| ())),
                    };
                    let Some(published) = published else {
                        return Ok(false);
                    };
                    let Some((unsaved, worker)) = rotation.ends() else {
                        unreachable!("matched above");
                    };
                    // Joined later, off the request path (`reap_workers`).
                    self.ended_workers.push(worker);
                    let installed = match published {
                        Ok(written) => written.and_then(|written| self.installed(written)),
                        Err(()) => {
                            // Its image, if it made one, is left behind.
                            remove_leftover_temps(&self.at.temp_dir);
                            Err(OpenError::WriterLock(std::io::Error::other(
                                "checkpoint_worker_panicked",
                            )))
                        }
                    };
                    match installed {
                        Ok(()) => self.ended_workers.extend(handover::free(unsaved.state)),
                        Err(error) => {
                            // An attempt writes the whole state: the next
                            // one waits for as much log again.
                            let retry = Some(self.retry(rotation.sealed_len, total));
                            rotation.checkpoint = Checkpoint::Pending { unsaved, retry };
                            self.checkpoint_failed(&error);
                            return Err(error);
                        }
                    }
                }
                Checkpoint::Installed => {
                    if let Err(error) = self.promote(rotation) {
                        self.failed(&error);
                        return Err(error);
                    }
                    return Ok(true);
                }
            }
        }
    }

    /// Where the rotation stands, for the statistics.
    fn rotation_phase(&self) -> u8 {
        match self.stage.checkpoint() {
            None => 0,
            Some(Checkpoint::Pending { .. }) => 1,
            Some(Checkpoint::Writing { .. }) => 2,
            Some(Checkpoint::Installed) => 3,
        }
    }

    /// When a failed attempt is made again: once the log grew by the
    /// threshold, and at the latest when `.mlog.next` reaches its cap, so
    /// that only an attempt that fails again or is slower than the log
    /// makes a frame wait or be refused there.
    fn retry(&self, sealed_len: u64, total: u64) -> Retry {
        let cap = sealed_len.saturating_add(self.cap());
        Retry {
            at: total.saturating_add(self.checkpoint_bytes).min(cap),
            after: Instant::now() + self.retry_pause(),
        }
    }

    fn checkpoint_failed(&mut self, error: &OpenError) {
        self.stats.failures += 1;
        self.failed(error);
    }

    /// The most that `.mlog.next` holds before the frame that crosses it.
    pub(super) fn cap(&self) -> u64 {
        self.checkpoint_bytes.saturating_mul(2)
    }

    /// Refuses the frame that would end the segment appended to at
    /// `needed_end` if it may not be written. Under a rotation, `.mlog.next`
    /// holds at most `2 × checkpoint_bytes` (one frame may cross the line):
    /// there the writer takes the remaining steps of the rotation first,
    /// without ever waiting for the worker. While the worker is still writing
    /// the image the frame is refused at once (the backpressure of a checkpoint
    /// slower than the log); a finished image is installed and `.mlog.next`
    /// promoted, then the frame is written; a failed checkpoint is attempted at
    /// most once per `CHECKPOINT_RETRY_AFTER` and the frame refused meanwhile.
    ///
    /// `Unavailable` where the same frame passes later with nothing else done:
    /// the image is being written, or is to be made again and no name is owed a
    /// sync. `Io` for the rest: a failed promotion, a stall, a repair.
    ///
    /// A refused command is answered as a failed write (`Commit` unknown)
    /// although it was not written: the store contract has no other answer for
    /// "not written" than `FailingMedium`, which means a medium declared
    /// failing, and the runtime treats every unknown cause alike. Disk use stays
    /// below the sealed segment, the cap and one frame, a preallocation chunk,
    /// one image and the sort of one of its indexes.
    pub(super) fn within_cap(&mut self, needed_end: u64) -> Result<(), ReadError> {
        let cap = self.cap();
        if self.log.len() < cap || needed_end <= cap {
            return Ok(());
        }
        let paused = match self.stage.checkpoint() {
            None => return Ok(()),
            Some(Checkpoint::Pending { retry, .. }) => {
                retry.is_some_and(|retry| Instant::now() < retry.after)
            }
            Some(_) => false,
        };
        if !paused {
            let started = Instant::now();
            let advanced = self.advance_rotation(Advance::AtCap);
            if !matches!(self.stage.checkpoint(), Some(Checkpoint::Writing { .. })) {
                let s = &mut self.stats;
                record(
                    &mut s.cap_waits,
                    &mut s.cap_wait_us_total,
                    &mut s.cap_wait_us_max,
                    elapsed_us(started),
                );
            }
            if advanced.is_ok() && self.stage.rotation().is_none() {
                return Ok(());
            }
        }
        self.stats.cap_refusals += 1;
        if matches!(self.stage.checkpoint(), Some(Checkpoint::Writing { .. })) {
            self.stats.cap_stalls += 1;
        }
        match self.stage.refused() {
            Some(refused) if !self.health.is_stalled() => {
                self.health.refuses(refused);
                Err(ReadError::Unavailable)
            }
            _ => Err(ReadError::Io),
        }
    }

    /// Joins a worker still writing an image and removes the image: the
    /// store dropped leaves the pair a crash would leave, which recovery
    /// completes. The worker's share of the lease ends before the store's.
    pub(super) fn join_worker(&mut self) {
        let Stage::Rotating(rotation) = &mut self.stage else {
            return;
        };
        let Checkpoint::Writing { done, .. } = &rotation.checkpoint else {
            return;
        };
        match done.wait() {
            Ok(Ok(Written::Image(image))) => {
                let _ = remove_file(&image.path);
            }
            Ok(Ok(Written::Changes(_)) | Err(_)) => {}
            Err(_) => remove_leftover_temps(&self.at.temp_dir),
        }
        if let Some((unsaved, worker)) = rotation.ends() {
            rotation.checkpoint = Checkpoint::Pending {
                unsaved,
                retry: None,
            };
            self.ended_workers.push(worker);
        }
    }

    /// Forgets the threads of ended workers that have finished; never
    /// waits. `Drop` joins the others.
    fn reap_workers(&mut self) {
        self.ended_workers.retain(|worker| !worker.is_finished());
    }

    /// Renames `.mlog.next` over `.mlog`, once the checkpoint that
    /// supersedes `.mlog` is durable, and syncs the directory.
    fn promote(&mut self, rotation: &Rotation) -> Result<(), OpenError> {
        self.settle_directory()?;
        self.points
            .pass(StorePoint::Promoting)
            .map_err(OpenError::WriterLock)?;
        // Only the file appended to is promoted: another one at
        // `.mlog.next` is someone else's, and is neither moved nor
        // overwritten.
        if !names(&self.next_path, rotation.next_id) {
            return Err(self.stall());
        }
        let renamed = std::fs::rename(&self.next_path, &self.wal_path)
            .and_then(|()| self.points.pass(StorePoint::PromotedRenamed));
        // Reconciled by identity whatever the rename reported: a success is
        // no proof that `.mlog` names the file appended to.
        if names(&self.wal_path, rotation.next_id) && names_nothing(&self.next_path) {
            // The rename took effect.
        } else if names(&self.next_path, rotation.next_id) {
            // Not done: attempted again later.
            return Err(OpenError::WriterLock(renamed.err().unwrap_or_else(|| {
                std::io::Error::other("log_promotion_not_done")
            })));
        } else if renamed.is_ok() && names_nothing(&self.next_path) {
            // Reported done, but `.mlog` does not name the file appended
            // to (or its identity cannot be read): the frames since `R1`
            // may lie in a file no name leads to. The whole state is
            // checkpointed and a fresh log rooted there (`repair_now`),
            // before any other frame is written. A file left at
            // `.mlog.next` is no state the store leaves: a stall below. The
            // names are synced before that checkpoint: a state later than
            // both segments beside the pair is one that no open takes.
            self.dir_sync_due = true;
            self.stage = Stage::Repairing(Repair::WHOLE);
            return Ok(());
        } else {
            return Err(self.stall());
        }
        // The checkpoint is durable. A failed sync here leaves the directory
        // sync due: no frame is written, so none acknowledged, until it
        // succeeds (`settle_names`), since the frames appended from now
        // on must be reachable by the durable name `.mlog`.
        let promoted_sync = self.points.sync(StorePoint::PromotedDirSync, || {
            sync_parent_dir(&self.wal_path)
        });
        match promoted_sync {
            Ok(()) => self.health.checkpoint_made(),
            Err(error) => {
                self.dir_sync_due = true;
                self.failed(&error);
            }
        }
        Ok(())
    }

    /// The repair due before a frame. An attempt of its checkpoint writes
    /// the whole state: once one failed, the next is made at the first
    /// frame after `CHECKPOINT_RETRY_AFTER`, and the frames before are
    /// refused. Once the checkpoint is made, the fresh log alone is
    /// attempted again at every frame: it costs one small file.
    pub(super) fn repair_paced(&mut self) -> Result<(), OpenError> {
        match self.stage {
            Stage::Appending { .. } | Stage::Rotating(_) => Ok(()),
            Stage::Repairing(Repair::Checkpoint {
                retry_after: Some(at),
                ..
            }) if Instant::now() < at => Err(OpenError::WriterLock(std::io::Error::other(
                "log_repair_pending",
            ))),
            Stage::Repairing(_) => self.repair_now(),
        }
    }

    /// Repairs the log: checkpoints the whole state at the current revision,
    /// durably, then replaces `.mlog` with a fresh log rooted there.
    pub(super) fn repair_now(&mut self) -> Result<(), OpenError> {
        self.repair_steps()
            .inspect_err(|error| self.checkpoint_failed(error))
    }

    fn repair_steps(&mut self) -> Result<(), OpenError> {
        if let Stage::Repairing(Repair::Checkpoint { state, .. }) = &mut self.stage {
            let state = (state.take()).unwrap_or_else(|| Box::new(self.store.share_for_file()));
            if let Err(error) = self.save(&state) {
                self.stage = Stage::Repairing(Repair::Checkpoint {
                    state: Some(state),
                    retry_after: Some(Instant::now() + CHECKPOINT_RETRY_AFTER),
                });
                return Err(error);
            }
            self.stage = Stage::Repairing(Repair::Log);
        }
        if self.stage.is_repair() {
            // The fresh log claims that checkpoint: it is durable first.
            self.settle_directory()?;
            let revision = self.store.revision;
            let incarnation = self.store.ledger.incarnation();
            self.log = write_fresh_wal_atomic(
                &mut self.points,
                &self.at.temp_dir,
                &self.wal_path,
                incarnation,
                revision,
            )?;
            self.stage = Stage::Appending {
                until: self.checkpoint_bytes,
            };
            self.health.checkpoint_made();
        }
        Ok(())
    }

    /// After a committed frame: advances a rotation in progress, or starts
    /// one when the log reached its threshold. The commit that brought the
    /// log here is synchronised and stays valid whatever happens here.
    pub(super) fn maybe_compact(&mut self) {
        self.store.let_some_go();
        self.reap_workers();
        let until = match self.stage {
            Stage::Appending { until } => until,
            Stage::Rotating(_) => return self.harvest(),
            // No frame is committed before it is made.
            Stage::Repairing(_) => return,
        };
        if self.log.len() < until {
            return;
        }
        let started = Instant::now();
        let rotated = self.start_rotation();
        if self.stage.rotation().is_some() {
            let s = &mut self.stats;
            record(
                &mut s.rotations,
                &mut s.rotation_us_total,
                &mut s.rotation_us_max,
                elapsed_us(started),
            );
        }
        if let Err(error) = &rotated
            && !self.stage.is_repair()
        {
            // The log goes on growing: the operator hears of it now, not at
            // the stop or the start that needs the checkpoint.
            self.checkpoint_failed(error);
        }
        if let Stage::Appending { until } = &mut self.stage {
            // A rotation that could not start waits for as much log again.
            *until = self.log.len().saturating_add(self.checkpoint_bytes);
        }
        // The worker writes the image; the writer goes on committing.
        let _ = self.advance_rotation(Advance::Background);
    }

    /// Takes the steps of the rotation in progress that wait for nothing.
    fn harvest(&mut self) {
        let before = self.rotation_phase();
        let started = Instant::now();
        let _ = self.advance_rotation(Advance::Background);
        if self.stage.is_repair() {
            let _ = self.repair_now();
        }
        if self.rotation_phase() != before {
            let s = &mut self.stats;
            record(
                &mut s.harvests,
                &mut s.harvest_us_total,
                &mut s.harvest_us_max,
                elapsed_us(started),
            );
        }
    }
}
