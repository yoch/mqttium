//! The journal's file, one segment of it at a time: the calls on it, and
//! what brings it back to whole lines after one it refused.
use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::{FileExt as _, MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

#[cfg(test)]
pub(crate) mod faults;
#[cfg(test)]
mod tests;

/// The mode of a journal file: the broker's records are its own.
const FILE_MODE: u32 = 0o600;
const NOT_REGULAR: &str = "event path is not a regular file";
/// The least room a try reserves past the file's lines: without it, a disk
/// still full could take a line in what is left of the file's last block,
/// and refuse the next.
#[cfg(target_os = "linux")]
const ROOM: usize = 64 * 1024;

/// The open file, and where it and the segment before it are.
pub(super) struct Segment {
    file: File,
    path: PathBuf,
    previous: PathBuf,
    /// The bytes of its whole lines: what follows them is part of a line.
    bytes: usize,
    #[cfg(test)]
    pub(super) faults: std::sync::Arc<std::sync::Mutex<faults::Faults>>,
}

fn locked_elsewhere(_: std::fs::TryLockError) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "event file is locked by another run",
    )
}

/// The file that `path` names, which must be a regular one, if it names any.
fn regular(path: &Path, refusal: &'static str) -> io::Result<Option<Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(there) if there.file_type().is_file() => Ok(Some(there)),
        Ok(_) => Err(io::Error::new(io::ErrorKind::InvalidInput, refusal)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Puts the lines of `prior`, the locked file at `path`, at the end of
/// `previous`, and removes it. Whether it did: it does so only between two
/// whole journals that the broker alone can read, `max_bytes` long together
/// at most. Otherwise, and after an error, both files are as they were.
fn gathered(path: &Path, prior: &File, previous: &Path, max_bytes: usize) -> io::Result<bool> {
    let (from, there) = (prior.metadata()?, std::fs::symlink_metadata(previous)?);
    let own = |file: &Metadata| {
        file.is_file() && file.nlink() == 1 && file.mode() & 0o077 == 0 && file.uid() == from.uid()
    };
    let room = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    let fit = from
        .len()
        .checked_add(there.len())
        .is_some_and(|both| both <= room);
    if !own(&from) || !own(&there) || !fit {
        return Ok(false);
    }
    let into = OpenOptions::new().read(true).append(true).open(previous)?;
    let mut lines = File::open(path)?;
    if into.try_lock().is_err()
        || !same_file(&into.metadata()?, &there)
        || !same_file(&lines.metadata()?, &from)
        || !whole_journal(&into, there.len())?
        || !whole_journal(&lines, from.len())?
    {
        return Ok(false);
    }
    add_lines(&into, there.len(), &mut lines, from.len(), || {
        if !same_file(&std::fs::symlink_metadata(path)?, &from) {
            return Err(io::ErrorKind::NotFound.into());
        }
        std::fs::remove_file(path)
    })?;
    Ok(true)
}

/// Adds `bytes` of `lines` at the end of `into`, `before` long, then calls
/// `removed`, once they would outlive the machine: after an error `into` is
/// as it was.
fn add_lines(
    into: &File,
    before: u64,
    lines: &mut impl io::Read,
    bytes: u64,
    removed: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let added = (|| {
        if io::copy(&mut lines.take(bytes), &mut &*into)? != bytes {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        into.sync_data()?;
        removed()
    })();
    if added.is_err() {
        into.set_len(before)?;
    }
    added
}

fn same_file(one: &Metadata, other: &Metadata) -> bool {
    (one.dev(), one.ino()) == (other.dev(), other.ino())
}

/// Whether `file`, `bytes` long, begins as a record and ends with a line.
fn whole_journal(file: &File, bytes: u64) -> io::Result<bool> {
    let Some(end) = bytes.checked_sub(1) else {
        return Ok(true);
    };
    let (mut first, mut last) = ([0], [0]);
    file.read_exact_at(&mut first, 0)?;
    file.read_exact_at(&mut last, end)?;
    Ok((first, last) == (*b"{", *b"\n"))
}

impl Segment {
    /// Opens the first segment of a run at `path`. The file a prior run left
    /// there goes at the end of the previous one, or takes its place when the
    /// two are over `max_bytes`: a service started again and again keeps the
    /// journal of the run that failed first.
    pub(super) fn open(path: &Path, max_bytes: usize) -> io::Result<Self> {
        let mut name = path.as_os_str().to_owned();
        name.push(".previous");
        let previous = PathBuf::from(name);
        regular(&previous, "previous event path is not a regular file")?;
        // The exclusive lock of the prior file comes first: the journal of a
        // live broker is never displaced. It is held until the new file has
        // its own.
        let held_prior = if regular(path, NOT_REGULAR)?.is_some() {
            let existing = OpenOptions::new().write(true).open(path)?;
            existing.try_lock().map_err(locked_elsewhere)?;
            if !gathered(path, &existing, &previous, max_bytes).unwrap_or(false) {
                std::fs::rename(path, &previous)?;
            }
            Some(existing)
        } else {
            None
        };
        let file = Self::new_file(path)?;
        drop(held_prior);
        Ok(Self {
            file,
            path: path.to_owned(),
            previous,
            bytes: 0,
            #[cfg(test)]
            faults: std::sync::Arc::default(),
        })
    }

    /// A segment that keeps nothing.
    #[cfg(all(loom, test))]
    pub(super) fn nowhere() -> Self {
        let nowhere = PathBuf::from("/dev/null");
        Self {
            file: OpenOptions::new().write(true).open(&nowhere).unwrap(),
            path: nowhere.clone(),
            previous: nowhere,
            bytes: 0,
            faults: std::sync::Arc::default(),
        }
    }

    fn new_file(path: &Path) -> io::Result<File> {
        let file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .mode(FILE_MODE)
            .open(path)?;
        file.try_lock().map_err(locked_elsewhere)?;
        Ok(file)
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Writes whole `lines` at the end of the file. When it refuses them,
    /// [`Self::bytes`] has grown by those it took whole.
    pub(super) fn append(&mut self, lines: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        let (lines, refused) = faults::append(&self.faults, lines);
        let mut taken = 0;
        let mut written = Ok(());
        while written.is_ok() && taken < lines.len() {
            match self.file.write(&lines[taken..]) {
                Ok(0) => written = Err(io::ErrorKind::WriteZero.into()),
                Ok(more) => taken += more,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => written = Err(error),
            }
        }
        let whole = lines[..taken].iter().rposition(|byte| *byte == b'\n');
        self.bytes += whole.map_or(0, |end| end + 1);
        #[cfg(test)]
        let written = written.and(refused);
        written
    }

    pub(super) fn sync(&mut self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Sync)?;
        self.file.sync_data()
    }

    /// Opens the next segment at the path. This file becomes the previous
    /// one, unless the path leads elsewhere already.
    pub(super) fn rotate(&mut self) -> io::Result<()> {
        if !self.reopen()? {
            self.set_aside()?;
            self.create()?;
        }
        Ok(())
    }

    /// Opens the path again when it no longer leads to the open file: a
    /// program that rotates logs moved it, or a change of segment stopped
    /// halfway. Whether it did. An empty file there is used as it is, with
    /// the owner and the mode that program gave it; any other becomes the
    /// previous segment, as at the start of a run, unless another run writes
    /// it. After an error the open file is still in use.
    pub(super) fn reopen(&mut self) -> io::Result<bool> {
        if self.is_at_its_path()? {
            return Ok(false);
        }
        // Its lock is held until the new file has its own, as at the start.
        let found = match regular(&self.path, NOT_REGULAR)? {
            Some(there) => {
                let file = OpenOptions::new().append(true).open(&self.path)?;
                file.try_lock().map_err(locked_elsewhere)?;
                if there.len() == 0 {
                    self.file = file;
                    self.bytes = 0;
                    return Ok(true);
                }
                self.set_aside()?;
                Some(file)
            }
            None => None,
        };
        self.create()?;
        drop(found);
        Ok(true)
    }

    /// The file at the path becomes the previous segment, if one is still
    /// there.
    fn set_aside(&self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Rename)?;
        match std::fs::rename(&self.path, &self.previous) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            renamed => renamed,
        }
    }

    fn create(&mut self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Create)?;
        self.file = Self::new_file(&self.path)?;
        self.bytes = 0;
        Ok(())
    }

    /// Leaves a file that refused a call ready for `lines` bytes more.
    /// Whether it is a new one: the path no longer named the open file, or
    /// someone shortened it.
    pub(super) fn make_ready(&mut self, lines: usize) -> io::Result<bool> {
        let mut renewed = self.reopen()?;
        if !self.holds_its_lines()? {
            self.rotate()?;
            renewed = true;
        }
        self.cut()?;
        self.reserve(lines)?;
        Ok(renewed)
    }

    /// Whether the open file is at least as long as the lines written to it.
    fn holds_its_lines(&self) -> io::Result<bool> {
        Ok(self.file.metadata()?.len() >= u64::try_from(self.bytes).unwrap_or(u64::MAX))
    }

    fn is_at_its_path(&self) -> io::Result<bool> {
        let there = match std::fs::symlink_metadata(&self.path) {
            Ok(there) => there,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        Ok(same_file(&there, &self.file.metadata()?))
    }

    /// Leaves whole lines alone in a file nobody shortened, as far as it
    /// lets itself be cut.
    pub(super) fn leave_whole(&mut self) {
        if self.holds_its_lines().is_ok_and(|holds| holds) {
            let _ = self.cut();
        }
    }

    /// Cuts off what follows the last whole line.
    fn cut(&mut self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Cut)?;
        let end = u64::try_from(self.bytes).unwrap_or(u64::MAX);
        self.file.set_len(end)
    }

    /// Reserves room for `lines` bytes past the last line, [`ROOM`] at
    /// least, without a change of the file's size. A file system that cannot
    /// is asked by the write that follows.
    #[cfg_attr(
        not(target_os = "linux"),
        allow(
            unused_variables,
            clippy::unnecessary_wraps,
            clippy::unused_self,
            reason = "Linux alone reserves"
        )
    )]
    fn reserve(&self, lines: usize) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Reserve)?;
        #[cfg(target_os = "linux")]
        {
            use nix::errno::Errno;
            use nix::fcntl::{FallocateFlags, fallocate};
            // Nor is one asked for an offset that the system cannot say.
            let (Ok(end), Ok(room)) = (self.bytes.try_into(), lines.max(ROOM).try_into()) else {
                return Ok(());
            };
            match fallocate(&self.file, FallocateFlags::FALLOC_FL_KEEP_SIZE, end, room) {
                Ok(()) | Err(Errno::EOPNOTSUPP | Errno::ENOSYS) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
