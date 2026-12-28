//! The writer's lock: what makes one process the only writer of a store.
//!
//! It is an exclusive, non-blocking advisory lock (`File::try_lock`, `flock` on
//! Linux) on a file beside the database, `<database>.writer-lock`. A store takes
//! it before it touches the database and holds it for its whole life. It is
//! released when the store is dropped, after its connections are closed, and by
//! the kernel when the process dies, a `SIGKILL` included. A second writer while
//! the first lives is refused at once with `OpenError::WriterAlive`, from this
//! process or another. `inspect` does not take it.
//!
//! The lock file is never removed by the store: a removal would let two
//! writers lock two different files of the same name. Its existence alone
//! means nothing; only the lock held on it does. What the lock does not
//! guarantee: an advisory lock does not stop a program that ignores it
//! (another SQLite client opening the database directly), and file
//! systems over a network, where `flock` may not be shared between hosts,
//! are outside its perimeter.

use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::OpenError;

/// The path of the writer's lock of the database at `path`.
#[must_use]
pub fn writer_lock_path(path: &Path) -> PathBuf {
    let mut file = path.as_os_str().to_os_string();
    file.push(".writer-lock");
    PathBuf::from(file)
}

/// Takes the writer's lock of the database at `path`, without waiting.
/// The lock file is created if it is missing and never truncated or
/// removed.
pub fn acquire_writer_lock(path: &Path) -> Result<WriterLease, OpenError> {
    let lock_path = writer_lock_path(path);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(OpenError::WriterLock)?;
    match file.try_lock() {
        Ok(()) => match LeaseDirectory::bind(path, &file) {
            Ok(directory) => Ok(WriterLease {
                file,
                lock_path,
                directory,
            }),
            Err(error) => {
                let _ = file.unlock();
                Err(OpenError::WriterLock(error))
            }
        },
        Err(TryLockError::WouldBlock) => Err(OpenError::WriterAlive),
        Err(TryLockError::Error(error)) => Err(OpenError::WriterLock(error)),
    }
}

/// The directory of a path: its parent, the current one for a bare name.
pub(crate) fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// What tells one directory from another: its device and inode.
#[cfg(unix)]
type DirId = (u64, u64);
/// What tells one directory from another: its canonical path.
#[cfg(not(unix))]
type DirId = PathBuf;

/// The identity of the directory (or file) `path` reaches now.
fn entry_id(path: &Path) -> std::io::Result<DirId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path)?;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        std::fs::canonicalize(path)
    }
}

/// The directory a writer lease was taken in, bound when it is taken: a
/// path given later names the lease's store only if it reaches this
/// directory, and the lease's own operations reach it through what it
/// holds, never through a path resolved against the working directory of
/// the moment.
#[derive(Debug)]
struct LeaseDirectory {
    /// The directory, held open when this process may read it. One that it may
    /// not list is reached through its canonical path.
    handle: Option<File>,
    /// Its absolute, canonical path when the lease was taken.
    path: PathBuf,
    /// Its identity.
    id: DirId,
    /// The file name of the database in it.
    name: std::ffi::OsString,
}

impl LeaseDirectory {
    /// Binds the directory of `path`, and checks that `lock`, the lock file
    /// just taken, is its entry: a working directory changed meanwhile
    /// would otherwise bind the lease to a directory whose lock it does not
    /// hold.
    fn bind(path: &Path, lock: &File) -> std::io::Result<Self> {
        let name = path
            .file_name()
            .ok_or_else(|| std::io::Error::other("store_path_without_file_name"))?
            .to_os_string();
        let parent = parent_dir(path);
        let handle = match File::open(parent) {
            Ok(handle) => Some(handle),
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => None,
            Err(error) => return Err(error),
        };
        let canonical = std::fs::canonicalize(parent)?;
        let id = entry_id(&canonical)?;
        let directory = Self {
            handle,
            path: canonical,
            id,
            name,
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let held = lock.metadata()?;
            let opened = match &directory.handle {
                Some(handle) => {
                    let opened = handle.metadata()?;
                    opened.is_dir() && (opened.dev(), opened.ino()) == directory.id
                }
                None => true,
            };
            if !opened || entry_id(&directory.entry(".writer-lock")?)? != (held.dev(), held.ino()) {
                return Err(std::io::Error::other("store_directory_changed"));
            }
        }
        #[cfg(not(unix))]
        let _ = lock;
        Ok(directory)
    }

    /// A path reaching this directory now. On Linux it goes through the
    /// descriptor held, which reaches the directory itself whatever its
    /// name is now; elsewhere, without a descriptor or without `/proc`,
    /// through its canonical path, while that path still reaches it.
    fn reach(&self) -> std::io::Result<PathBuf> {
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle
            && proc_route()
        {
            use std::os::fd::AsRawFd;
            let held = PathBuf::from(format!("/proc/self/fd/{}", handle.as_raw_fd()));
            if entry_id(&held).is_ok_and(|id| id == self.id) {
                return Ok(held);
            }
        }
        if entry_id(&self.path)? == self.id {
            Ok(self.path.clone())
        } else {
            Err(std::io::Error::other("store_directory_moved"))
        }
    }

    /// The path of `<name><suffix>` in this directory, reached through
    /// [`reach`](Self::reach).
    fn entry(&self, suffix: &str) -> std::io::Result<PathBuf> {
        let mut name = self.name.clone();
        name.push(suffix);
        Ok(self.reach()?.join(name))
    }

    /// Whether `path` names the database of this directory: the same file
    /// name, in a directory that is this one now.
    fn names(&self, path: &Path) -> bool {
        path.file_name() == Some(self.name.as_os_str())
            && entry_id(parent_dir(path)).is_ok_and(|id| id == self.id)
    }
}

#[cfg(test)]
thread_local! {
    /// Set by a test of this thread: the lease's directory is reached as
    /// without `/proc`.
    static NO_PROC_ROUTE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the lease's directory may be reached through `/proc`.
#[cfg(target_os = "linux")]
fn proc_route() -> bool {
    #[cfg(test)]
    if NO_PROC_ROUTE.with(std::cell::Cell::get) {
        return false;
    }
    true
}

/// Closing one descriptor does not release a lock while a descriptor inherited
/// across fork still refers to the same open file description. The logical
/// owner explicitly releases its lease; a transient child descriptor carries
/// no authority after that point. This guard always outlives the connection.
#[derive(Debug)]
pub struct WriterLease {
    pub(crate) file: File,
    lock_path: PathBuf,
    directory: LeaseDirectory,
}

impl WriterLease {
    /// Path of the lock file held by this lease.
    #[must_use]
    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }

    /// Whether `path` names the store of this lease: its file name, in the
    /// directory the lease was taken in, however `path` reaches it.
    pub(crate) fn holds(&self, path: &Path) -> bool {
        self.directory.names(path)
    }

    /// The path of the store's entry `<name><suffix>`, reached through the
    /// directory the lease was taken in.
    pub(crate) fn entry(&self, suffix: &str) -> Result<PathBuf, OpenError> {
        self.directory.entry(suffix).map_err(OpenError::WriterLock)
    }
}

impl Drop for WriterLease {
    fn drop(&mut self) {
        // If unlocking fails, closing the descriptor remains conservative:
        // another opener still has to acquire the exclusive kernel lock.
        let _ = self.file.unlock();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remove_state_sidecars;

    /// A descriptor inherited across a fork refers to the same open file
    /// description. A duplicate kept beyond the life of the owner stands for it.
    #[test]
    fn dropping_a_lease_releases_it_even_if_its_descriptor_was_duplicated() {
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-duplicated-writer-lease-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).expect("isolated directory");
        let path = directory.join("store.sqlite");
        let lease = acquire_writer_lock(&path).expect("the lease");
        let inherited = lease.file.try_clone().expect("duplicated descriptor");
        let refused = || matches!(acquire_writer_lock(&path), Err(OpenError::WriterAlive));
        assert!(refused());
        drop(lease);
        let next = acquire_writer_lock(&path).expect("the owner released its lease");
        drop(inherited);
        assert!(
            refused(),
            "closing the old duplicate must not release the new owner's lease"
        );
        drop(next);
        drop(acquire_writer_lock(&path).expect("the next owner also releases its lease"));
        std::fs::remove_dir_all(directory).expect("cleanup");
    }

    /// Without the route through `/proc` the lease reaches its directory by
    /// the canonical path it was taken under: once the directory is renamed
    /// that path reaches nothing, and the removal of its sidecars is
    /// refused, every sidecar kept.
    #[test]
    fn a_lease_without_the_proc_route_refuses_to_remove_sidecars_of_a_moved_directory() {
        NO_PROC_ROUTE.with(|off| off.set(true));
        let root =
            std::env::temp_dir().join(format!("mqttiumd-lease-fallback-{}", std::process::id()));
        let (a, moved) = (root.join("a"), root.join("moved"));
        std::fs::create_dir_all(&a).expect("isolated directory");
        let lease = acquire_writer_lock(&a.join("state.sqlite")).expect("the lease");
        std::fs::rename(&a, &moved).expect("the directory moves");
        let sidecars = [
            moved.join("state.sqlite-wal"),
            moved.join("state.sqlite-shm"),
        ];
        for sidecar in &sidecars {
            std::fs::write(sidecar, b"live").expect("a sidecar");
        }
        let removed = remove_state_sidecars(&moved.join("state.sqlite"), &lease);
        assert!(
            matches!(removed, Err(OpenError::WriterLock(_))),
            "the removal is refused: {removed:?}"
        );
        for sidecar in &sidecars {
            assert!(sidecar.exists(), "{} is kept", sidecar.display());
        }
        drop(lease);
        NO_PROC_ROUTE.with(|off| off.set(false));
        std::fs::remove_dir_all(root).expect("cleanup");
    }
}
