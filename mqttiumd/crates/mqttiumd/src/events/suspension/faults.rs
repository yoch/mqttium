//! The calls of the journal on its file, which a test makes fail and reads.
use nix::errno::Errno;
use std::fs::File;
use std::io::{self, Write as _};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Call {
    Append,
    Sync,
    Rename,
    Create,
    Cut,
    Reserve,
}

/// What a full disk refuses.
pub(crate) const FULL_DISK: [Call; 2] = [Call::Append, Call::Reserve];

#[derive(Default)]
pub(crate) struct Faults {
    /// The calls that fail, and with what.
    refused: Vec<(Call, i32)>,
    /// What a refused write still takes, in bytes, at each call.
    taken: usize,
    /// Every call made, refused or not, and the thread that made it.
    pub(crate) calls: Vec<(Call, String)>,
    /// Run once by the next call of this kind, before it.
    pub(crate) meanwhile: Option<(Call, Box<dyn FnOnce() + Send>)>,
}

impl Faults {
    pub(crate) fn refuse(&mut self, calls: &[Call], errno: Errno, taken: usize) {
        self.refused = calls.iter().map(|call| (*call, errno as i32)).collect();
        self.taken = taken;
    }
}

/// `call` is about to be made: the error it fails with instead, if any.
pub(crate) fn injected(faults: &Mutex<Faults>, call: Call) -> io::Result<()> {
    let mut held = faults.lock().unwrap();
    let name = std::thread::current().name().unwrap_or("").to_owned();
    held.calls.push((call, name));
    let meanwhile = held.meanwhile.take_if(|(at, _)| *at == call);
    drop(held);
    if let Some((_, meanwhile)) = meanwhile {
        meanwhile();
    }
    let held = faults.lock().unwrap();
    match held.refused.iter().find(|(refused, _)| *refused == call) {
        Some((_, errno)) => Err(io::Error::from_raw_os_error(*errno)),
        None => Ok(()),
    }
}

/// A write of `bytes`, cut short when it is refused.
pub(crate) fn append(faults: &Mutex<Faults>, file: &mut File, bytes: &[u8]) -> io::Result<()> {
    if let Err(error) = injected(faults, Call::Append) {
        let taken = faults.lock().unwrap().taken.min(bytes.len());
        file.write_all(&bytes[..taken])?;
        return Err(error);
    }
    file.write_all(bytes)
}
