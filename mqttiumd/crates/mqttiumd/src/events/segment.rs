//! The journal's file, one segment of it at a time: the calls on it, and
//! what brings it back to whole lines after one it refused.
use std::fs::{File, OpenOptions};
use std::io::{self, Seek as _, SeekFrom, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

#[cfg(test)]
pub(crate) mod faults;

/// The mode of a journal file: the broker's records are its own.
const FILE_MODE: u32 = 0o600;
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
        "event file is locked by another process",
    )
}

/// Whether `path` names a file, which must then be a regular one.
fn is_there(path: &Path, refusal: &'static str) -> io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(there) if there.file_type().is_file() => Ok(true),
        Ok(_) => Err(io::Error::new(io::ErrorKind::InvalidInput, refusal)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

impl Segment {
    /// Opens the first segment of a run at `path`, the file a prior run left
    /// there becoming the previous one.
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let mut name = path.as_os_str().to_owned();
        name.push(".previous");
        let previous = PathBuf::from(name);
        is_there(&previous, "previous event path is not a regular file")?;
        // The exclusive lock of the prior file comes first: the journal of a
        // live broker is never displaced. It is held until the new file has
        // its own.
        let held_prior = if is_there(path, "event path is not a regular file")? {
            let existing = OpenOptions::new().write(true).open(path)?;
            existing.try_lock().map_err(locked_elsewhere)?;
            std::fs::rename(path, &previous)?;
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
            .write(true)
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

    /// Makes this file the previous segment, and opens the next one at its
    /// path.
    pub(super) fn rotate(&mut self) -> io::Result<()> {
        self.rename()?;
        self.create()
    }

    /// Opens the next segment, whatever the path names becoming the previous
    /// one. It can name nothing: someone removed the file, or a change of
    /// segment stopped after its first step.
    pub(super) fn renew(&mut self) -> io::Result<()> {
        match self.rename() {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => self.create(),
        }
    }

    fn rename(&self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Rename)?;
        std::fs::rename(&self.path, &self.previous)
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
        let renewed = !(self.is_at_its_path()? && self.holds_its_lines()?);
        if renewed {
            self.renew()?;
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
        let own = self.file.metadata()?;
        Ok((there.dev(), there.ino()) == (own.dev(), own.ino()))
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
        self.file.set_len(end)?;
        self.file.seek(SeekFrom::Start(end)).map(drop)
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
            let room = i64::try_from(lines.max(ROOM)).unwrap_or(i64::MAX);
            let end = i64::try_from(self.bytes).unwrap_or(i64::MAX - room);
            match fallocate(&self.file, FallocateFlags::FALLOC_FL_KEEP_SIZE, end, room) {
                Ok(()) | Err(Errno::EOPNOTSUPP | Errno::ENOSYS) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}
