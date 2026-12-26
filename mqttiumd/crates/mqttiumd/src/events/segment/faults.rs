//! The calls of the journal on its file, which a test makes fail and reads.
use nix::errno::Errno;
use std::io;
use std::sync::Mutex;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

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
    /// The next sync fails, once.
    pub(crate) fail_next_sync: bool,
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

/// A call that neither ends nor fails as long as this value lives.
pub(crate) struct Held {
    reached: Receiver<()>,
    _release: Sender<()>,
}

impl Held {
    /// Holds the next `call`.
    pub(crate) fn next(faults: &Mutex<Faults>, call: Call) -> Self {
        let (reaching, reached) = channel();
        let (release, released) = channel();
        let hold = move || {
            let _ = reaching.send(());
            // Its sender is dropped, never used.
            let _: Result<(), _> = released.recv();
        };
        faults.lock().unwrap().meanwhile = Some((call, Box::new(hold)));
        Self {
            reached,
            _release: release,
        }
    }

    /// Waits until a thread is in the call.
    pub(crate) fn wait_until_reached(&self) {
        self.reached
            .recv_timeout(Duration::from_secs(60))
            .expect("the call that is held is made");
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
    let mut held = faults.lock().unwrap();
    if call == Call::Sync && std::mem::take(&mut held.fail_next_sync) {
        return Err(io::Error::other("injected event sync failure"));
    }
    match held.refused.iter().find(|(refused, _)| *refused == call) {
        Some((_, errno)) => Err(io::Error::from_raw_os_error(*errno)),
        None => Ok(()),
    }
}

/// What a write of `lines` still takes of them, and what it then fails with.
pub(crate) fn append<'a>(faults: &Mutex<Faults>, lines: &'a [u8]) -> (&'a [u8], io::Result<()>) {
    let refused = injected(faults, Call::Append);
    let taken = if refused.is_err() {
        faults.lock().unwrap().taken.min(lines.len())
    } else {
        lines.len()
    };
    (&lines[..taken], refused)
}
