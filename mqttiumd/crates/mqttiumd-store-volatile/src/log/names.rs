//! The names of a store: the files beside it, their identity, and the directory of
//! its temporary files.
use super::*;

static ROTATE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Moves the counter of the temporary names of this process to `seq` at
/// least, in instrumented builds: a test reproduces the names a restarted
/// process with the same process id would give.
#[cfg(feature = "log-write-points")]
pub fn advance_temporary_names_to(seq: u64) {
    ROTATE_SEQ.fetch_max(seq, Ordering::Relaxed);
}

pub(super) fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mlog");
    PathBuf::from(name)
}

pub(super) fn next_path_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mlog.next");
    PathBuf::from(name)
}

/// The identity of a file, its device and inode: two names refer to the
/// same file exactly when their identities are equal.
pub(super) type FileId = (u64, u64);

#[cfg(unix)]
pub(super) fn file_id(meta: &std::fs::Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

/// Without an identity no reconciliation can prove anything: an ambiguous
/// rename is then an unexplained state, and every rotation finds the
/// identity of the log unproven and takes the repair (the whole state
/// checkpointed inline on the writer, the pause the rotation removes on
/// Unix); no rotation of its own reaches the promotion.
#[cfg(not(unix))]
pub(super) fn file_id(_meta: &std::fs::Metadata) -> Option<FileId> {
    None
}

/// The identity of the file of a descriptor. `Ok(None)` only on a platform
/// without identities; a failed read is an error, never taken for that.
pub(super) fn descriptor_id(file: &File) -> std::io::Result<Option<FileId>> {
    file.metadata().map(|meta| file_id(&meta))
}

pub(super) fn segment_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_segment_replaced"))
}

/// What a name of the store refers to, read without following a link.
pub(super) enum Named {
    Missing,
    File(Option<FileId>),
    Other,
}

pub(super) fn named(path: &Path) -> std::io::Result<Named> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Named::File(file_id(&meta))),
        Ok(_) => Ok(Named::Other),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Named::Missing),
        Err(error) => Err(error),
    }
}

/// Whether `path` names the file whose identity is `id`, known.
pub(super) fn names(path: &Path, id: Option<FileId>) -> bool {
    id.is_some() && matches!(named(path), Ok(Named::File(found)) if found == id)
}

/// Whether `path` is known to name nothing.
pub(super) fn names_nothing(path: &Path) -> bool {
    matches!(named(path), Ok(Named::Missing))
}

/// Whether `path` names the file whose identity is `id`, or no identity is
/// available to check (no device and inode on this platform: `id` is
/// `None` only there, see `descriptor_id`).
pub(super) fn still_names(path: &Path, id: Option<FileId>) -> bool {
    id.is_none() || names(path, id)
}

/// The identity of a prepared image: that of the descriptor it was written
/// and synced through, whatever its name holds since. A failed read is an
/// error: the checks around the rename cannot be made, so the image is not
/// installed.
pub(super) fn image_id(
    points: &mut Points,
    image: &PreparedImage,
) -> std::io::Result<Option<FileId>> {
    points
        .pass(StorePoint::ImageIdentifying)
        .and_then(|()| descriptor_id(&image.file))
}

fn image_replaced() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("checkpoint_image_replaced"))
}

/// Renames the prepared image over `path`, and only that image: its
/// temporary name must name the file of its descriptor just before the
/// rename, and `path` that file just after. Linux renames names, not
/// descriptors: `linkat` from the descriptor (through `/proc/self/fd`) cannot
/// replace an existing name, so it cannot install a checkpoint atomically.
/// The check around the rename meets a change only from the effective user
/// itself, since no one else may change a name in the private temporary
/// directory (`own_temp_dir`). Either check failing, or the identity of the
/// image unreadable, is an error; the image is removed only when it was not
/// renamed.
/// Gives the identity of the image.
pub(super) fn rename_pinned(
    points: &mut Points,
    image: &PreparedImage,
    path: &Path,
) -> Result<Option<FileId>, OpenError> {
    let id = match image_id(points, image) {
        Ok(id) => id,
        Err(error) => {
            let _ = remove_file(&image.path);
            return Err(OpenError::WriterLock(error));
        }
    };
    if !still_names(&image.path, id) {
        return Err(image_replaced());
    }
    if let Err(error) = std::fs::rename(&image.path, path) {
        let _ = remove_file(&image.path);
        return Err(OpenError::WriterLock(error));
    }
    if !still_names(path, id) {
        return Err(image_replaced());
    }
    Ok(id)
}

/// A new segment's temporary name, in the temporary directory of the store.
pub(super) fn wal_temp_path(temp_dir: &Path) -> PathBuf {
    let seq = ROTATE_SEQ.fetch_add(1, Ordering::Relaxed);
    temp_dir.join(format!("mlog.rotate.{}.{seq}.tmp", std::process::id()))
}

/// The directory of the temporary files of the store at `db_path`:
/// `<path>.mqttiumd-tmp`, beside it, on its file system.
fn temp_dir_for(db_path: &Path) -> PathBuf {
    let mut name = db_path.as_os_str().to_os_string();
    name.push(".mqttiumd-tmp");
    PathBuf::from(name)
}

/// The file that records that the store owns its temporary directory, and
/// its exact content.
const TEMP_OWNER: &str = "owner";
const TEMP_MARKER: &[u8] = b"mqttiumd log store temporary directory\n";
fn temp_dir_not_owned() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_temporary_directory_not_owned"))
}

fn temp_dir_unmarked() -> OpenError {
    OpenError::WriterLock(std::io::Error::other("log_temporary_directory_unmarked"))
}

/// Renames `from` to `to` only if `to` does not exist, atomically where
/// the platform can (`renameat2` with `RENAME_NOREPLACE` on Linux); an
/// existing `to` is `AlreadyExists` and is not touched.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(super) fn rename_no_replace(from: &Path, to: &Path) -> std::io::Result<()> {
    use nix::fcntl::{AT_FDCWD, RenameFlags, renameat2};
    renameat2(AT_FDCWD, from, AT_FDCWD, to, RenameFlags::RENAME_NOREPLACE)
        .map_err(std::io::Error::from)
}

/// Elsewhere (musl and other C libraries, other systems: the `nix` crate
/// exposes `renameat2` with the GNU C library only) the absence is checked
/// just before the rename. In the window between the two, a directory
/// another process created at `to` (empty) would be replaced: the
/// stable-directory assumption of record 0075 excludes it.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(super) fn rename_no_replace(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(to) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => std::fs::rename(from, to),
        Err(error) => Err(error),
        Ok(_) => Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists)),
    }
}

/// Publishes the temporary directory `dir`, marked, in one step: a new
/// directory is built under a fresh name beside it
/// (`<dir>.<pid>.<seq>.new`, mode `0o700`), its ownership record created
/// there as a new file (never an existing one), written and synced, the
/// directory synced, then renamed to `dir` only if `dir` does not exist,
/// and the parent directory synced. `dir` is therefore absent or a whole
/// marked directory. A failure before the rename removes what this call
/// built; an interrupted open leaves the built directory under its fresh
/// name, which no open adopts or removes (the operator removes it). A
/// `dir` created meanwhile by anyone is refused, untouched.
fn publish_temp_dir(points: &mut Points, dir: &Path) -> Result<(), OpenError> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    // A name an interrupted open left (a restarted process can have the
    // same process id and counter, as process 1 of a container) is never
    // adopted nor removed: the next name is taken.
    let mut tries = 0;
    let built = loop {
        let seq = ROTATE_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut name = dir.as_os_str().to_os_string();
        name.push(format!(".{}.{seq}.new", std::process::id()));
        let built = PathBuf::from(name);
        match builder.create(&built) {
            Ok(()) => break built,
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && tries < BUILT_NAME_TRIES =>
            {
                tries += 1;
            }
            Err(error) => return Err(naming(&built, error)),
        }
    };
    let record = built.join(TEMP_OWNER);
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let marked = opts
        .open(&record)
        .and_then(|mut file| {
            file.write_all(TEMP_MARKER)
                .and_then(|()| points.pass(StorePoint::OwnerWritten))
                .and_then(|()| file.sync_all())
        })
        .and_then(|()| File::open(&built).and_then(|handle| handle.sync_all()))
        .and_then(|()| rename_no_replace(&built, dir));
    if let Err(error) = marked {
        let _ = remove_file(&record);
        let _ = std::fs::remove_dir(&built);
        return Err(if error.kind() == std::io::ErrorKind::AlreadyExists {
            temp_dir_not_owned()
        } else {
            // A file system without the rename that replaces nothing
            // (`EINVAL`), among others: the path and the cause are named.
            naming(&built, error)
        });
    }
    points.sync(StorePoint::OwnerRenamed, || sync_parent_dir(dir))
}

/// How many names already taken a publication of the temporary directory
/// skips before it gives up.
const BUILT_NAME_TRIES: u32 = 64;

/// `error`, of the operation on `path`, with the path in its message: the
/// operator sees which name to look at.
fn naming(path: &Path, error: std::io::Error) -> OpenError {
    let message = format!("{}: {error}", path.display());
    OpenError::WriterLock(std::io::Error::new(error.kind(), message))
}

/// Whether `record` is a regular file, read without following a link,
/// that holds exactly the ownership record: at most its length and one
/// byte are read.
fn holds_marker(record: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(record) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
        Ok(meta) if !meta.file_type().is_file() => return Ok(false),
        Ok(_) => {}
    }
    let mut bytes = Vec::with_capacity(TEMP_MARKER.len() + 1);
    File::open(record)?
        .take(TEMP_MARKER.len() as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(bytes == TEMP_MARKER)
}

/// Whether the directory `meta` describes is the effective user's own and
/// no one else may write to it: owned by the effective user of the process
/// and writable neither by its group nor by others. In such a directory no
/// other user can create, rename or remove a name, so the files the store
/// puts there keep the identity they were written with, and the identity
/// checks of the store only meet its own renames.
#[cfg(unix)]
fn private_to_this_user(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    meta.uid() == nix::unistd::geteuid().as_raw() && meta.mode() & 0o022 == 0
}

#[cfg(not(unix))]
fn private_to_this_user(_meta: &std::fs::Metadata) -> bool {
    true
}

/// Takes, under the writer lease, the temporary directory of the store at
/// `path`: published whole and marked when missing (`publish_temp_dir`);
/// adopted when it is a directory private to the effective user
/// (`private_to_this_user`) holding the whole ownership record, once it
/// and its name are synced (a directory seen after an interrupted open may
/// not be durable yet). Anything else at that name is refused and left
/// untouched: someone else's (`log_temporary_directory_not_owned`), or a
/// private directory without the whole record
/// (`log_temporary_directory_unmarked`), which the store never writes
/// into: a file there may be a link to someone's file. A file is never
/// deleted for its name alone: only files of a directory the store owns.
pub(super) fn own_temp_dir(points: &mut Points, path: &Path) -> Result<PathBuf, OpenError> {
    let dir = temp_dir_for(path);
    match std::fs::symlink_metadata(&dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            publish_temp_dir(points, &dir)?;
            return Ok(dir);
        }
        Err(error) => return Err(OpenError::WriterLock(error)),
        Ok(meta) if !meta.file_type().is_dir() || !private_to_this_user(&meta) => {
            return Err(temp_dir_not_owned());
        }
        Ok(_) => {}
    }
    points.sync(StorePoint::TempDirSync, || {
        sync_parent_dir(&dir)?;
        File::open(&dir)
            .and_then(|handle| handle.sync_all())
            .map_err(OpenError::WriterLock)
    })?;
    if holds_marker(&dir.join(TEMP_OWNER)).map_err(OpenError::WriterLock)? {
        Ok(dir)
    } else {
        Err(temp_dir_unmarked())
    }
}

/// Whether `name` is a temporary name the store gives in its directory:
/// `snapshot.<pid>.<seq>.tmp` (a checkpoint image), the `-journal` of
/// such an image (SQLite's, left by a crash while it is written), or
/// `mlog.rotate.<pid>.<seq>.tmp` (a new segment before its rename), with
/// `pid` and `seq` decimal.
fn is_store_temp(name: &str) -> bool {
    let ids = if let Some(rest) = name.strip_prefix("snapshot.") {
        rest.strip_suffix(".tmp")
            .or_else(|| rest.strip_suffix(".tmp-journal"))
    } else if let Some(rest) = name.strip_prefix("mlog.rotate.") {
        rest.strip_suffix(".tmp")
    } else {
        None
    };
    ids.is_some_and(is_pid_seq)
}

/// Whether `ids` is `<pid>.<seq>`, both decimal.
fn is_pid_seq(ids: &str) -> bool {
    let decimal = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    ids.split_once('.')
        .is_some_and(|(pid, seq)| decimal(pid) && decimal(seq))
}

/// The names of a store derived from a database name: a file that has one
/// of them beside it was opened as a store, by this binary or another.
const STORE_SUFFIXES: [&str; 6] = [
    ".writer-lock",
    ".mlog",
    ".mlog.next",
    "-wal",
    "-shm",
    ".mqttiumd-tmp",
];

/// Whether `path` is a regular file of the effective user, read without
/// following a link.
fn own_regular_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|meta| {
        #[cfg(unix)]
        let own = {
            use std::os::unix::fs::MetadataExt;
            meta.uid() == nix::unistd::geteuid().as_raw()
        };
        #[cfg(not(unix))]
        let own = true;
        meta.file_type().is_file() && own
    })
}

/// Whether the file at `path` is a checkpoint image an earlier binary of
/// this store wrote beside its database and a crash left: a regular file
/// of the effective user whose first bytes are a SQLite database header,
/// with no name of a store derived from it (see `STORE_SUFFIXES`).
fn is_image_left_beside(path: &Path) -> bool {
    if !own_regular_file(path) {
        return false;
    }
    for suffix in STORE_SUFFIXES {
        let mut derived = path.as_os_str().to_os_string();
        derived.push(suffix);
        if !names_nothing(Path::new(&derived)) {
            return false;
        }
    }
    let id = named(path).ok().and_then(|named| match named {
        Named::File(id) => id,
        _ => None,
    });
    let mut header = [0u8; 16];
    File::open(path)
        .and_then(|mut file| {
            let same = file.metadata().ok().as_ref().and_then(file_id) == id;
            file.read_exact(&mut header).map(|()| same)
        })
        .is_ok_and(|same| same && &header == b"SQLite format 3\0")
}

/// How many files beside the database at `path` look like checkpoint
/// images the binaries before the temporary directory of the store wrote
/// there and a crash left: `<name>.snapshot.<pid>.<seq>.tmp` (`<name>` the
/// file name of the database, `pid` and `seq` decimal) for which
/// `is_image_left_beside` holds. Nothing is removed: an operator's own
/// standalone SQLite backup can have that name, that header and no name
/// of a store beside it, so the predicate cannot tell the two apart. They
/// are reported (`Report::LeftBeside`), for the operator to
/// remove. Read under the writer lease; a directory that cannot be listed
/// gives none.
pub(super) fn images_left_beside(path: &Path) -> usize {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return 0;
    };
    let dir = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let prefix = format!("{name}.snapshot.");
    entries
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix(&prefix))
                .and_then(|rest| rest.strip_suffix(".tmp"))
                .is_some_and(is_pid_seq)
        })
        .filter(|entry| is_image_left_beside(&entry.path()))
        .count()
}

/// Removes the temporary files that a crash or a panicked worker left in
/// the temporary directory of the store, which it owns (`own_temp_dir`).
/// Called under the writer lease, when no image or segment of this store
/// is being written: at open before anything creates one, and after a
/// panicked worker was joined. None of them is needed: an image is
/// installed only by the writer that had it written, in the same process,
/// and a new segment is renamed by the call that wrote it or abandoned.
/// Only regular files with a temporary name are removed, on a best-effort
/// basis: a removal a power loss undoes is made again at the next open.
pub(super) fn remove_leftover_temps(temp_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(temp_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name.to_str().is_some_and(is_store_temp) && entry.file_type().is_ok_and(|t| t.is_file())
        {
            let _ = remove_file(entry.path());
        }
    }
}
