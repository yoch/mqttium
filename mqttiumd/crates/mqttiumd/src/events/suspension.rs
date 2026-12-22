//! The journal's file at [`Level::Ops`](super::Level::Ops) once it refuses
//! a line: a full disk or quota, a failing medium, a change of segment that
//! fails.
//!
//! The run goes on without the file. Every record still takes its sequence
//! number and reaches the other destinations; the file lacks it, and it is
//! counted by kind ([`Suspension`]). The journal's own thread
//! ([`Attendant`]) tries the file again, once per [`RETRY_INTERVAL`] and
//! without the journal's lock, so that no other thread waits for a try. A
//! try makes the file ready first ([`Repair`]): a line cut in its middle is
//! cut off, an unfinished change of segment is finished, a file that was
//! removed is opened again, and room is reserved. Then, under the lock and
//! as any record is, the lines that say what the file lacks are written,
//! and the writes resume.
//!
//! The numbers a file lacks are therefore exactly those it says it lacks.
use super::sink::{self, CLOSE_WAIT, Sink};
use super::{
    Events, FILE_MODE, JournalFile, Line, Log, MAX_TIMED_RECORD, Outputs, State, event_bytes,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Seek as _, SeekFrom};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

#[cfg(test)]
pub(crate) mod faults;
#[cfg(all(loom, test))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod tests;

/// The shortest time between two tries of a file that refuses its lines.
pub(super) const RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// The room a try reserves past the file's lines before the writes resume:
/// without it, a disk still full could take the first line in what is left
/// of the file's last block, and refuse the next.
#[cfg(target_os = "linux")]
const ROOM: i64 = 64 * 1024;
/// More than the lines that resume the writes take: the segment's marker,
/// the announcement, and the counts by kind.
const RESUME_BYTES: usize = 8 * MAX_TIMED_RECORD;
/// The kind of the records about a suspended file.
const ANNOUNCED: &str = "events_dropped";
/// Follows the kind of the lines the file lacks in the counts by kind.
const LOST: &str = "_lost";

/// A file that refuses its lines, since when, and what it lacks.
pub(super) struct Suspension {
    /// The file and what it needs; none while the journal's thread works
    /// on it.
    repair: Option<Repair>,
    /// When the first line was refused.
    began: Instant,
    /// The first sequence number the file lacks: it lacks every number from
    /// this one on.
    since_seq: u64,
    /// How many lines it lacks, and by kind.
    dropped: u64,
    kinds: BTreeMap<String, u64>,
    /// What refused the first of them, and at which step.
    cause: String,
    step: &'static str,
    /// The tries made.
    tries: u64,
    /// The stop asks for a try now.
    now: bool,
}

impl Suspension {
    /// The suspension that begins with the line of `since_seq`, refused
    /// with `error` at `step`.
    pub(super) fn new(
        repair: Repair,
        since_seq: u64,
        step: &'static str,
        error: &io::Error,
    ) -> Self {
        Self {
            repair: Some(repair),
            began: Instant::now(),
            since_seq,
            dropped: 0,
            kinds: BTreeMap::new(),
            cause: error.raw_os_error().map_or_else(
                || format!("{:?}", error.kind()),
                |code| format!("{:?}", nix::errno::Errno::from_raw(code)),
            ),
            step,
            tries: 0,
            now: false,
        }
    }

    /// One more line of `kind` the file lacks.
    pub(super) fn count(&mut self, kind: &str) {
        self.dropped = self.dropped.saturating_add(1);
        super::count(&mut self.kinds, kind);
    }

    /// The lines that resume the writes of the file `repair` made ready, at
    /// the numbers that follow the last given in `log`: a marker first in a
    /// new segment, then the announcement of what the file lacks, then its
    /// counts by kind. None without numbers left.
    fn resuming_lines(
        &self,
        log: &Log,
        repair: &Repair,
        time: Option<u64>,
    ) -> Option<Vec<(&'static str, Vec<u8>)>> {
        let mut lines = Vec::new();
        let mut seq = log.seq;
        let mut push = |kind: &'static str, fields: &dyn Fn(&mut Line<'_>)| {
            seq = seq.checked_add(1)?;
            let mut line = Vec::new();
            event_bytes(&mut line, seq, time, kind, log.pid, fields);
            lines.push((kind, line));
            Some(seq)
        };
        if self.opens_a_segment(repair) {
            let last = self.since_seq - 1;
            let (discarded, retained) = if repair.kept {
                (log.first_seq - 1, log.first_seq)
            } else {
                (last, log.seq.checked_add(1)?)
            };
            push("log_rotated", &|line| {
                super::rotation_marker(line, discarded, last, retained);
            })?;
        }
        let since_ms = self.began.elapsed().as_millis();
        let since_ms = u32::try_from(since_ms).unwrap_or(u32::MAX);
        push(ANNOUNCED, &|line| {
            line.object("details", |details| {
                details.str("cause", &self.cause);
                details.u64_text("dropped", self.dropped);
                details.u64("since_ms", since_ms.into());
                details.u64_text("since_seq", self.since_seq);
                details.str("sink", "file");
                details.str("state", "resumed");
                details.str("step", self.step);
            });
        })?;
        let kinds = self.kinds.iter();
        let lost = kinds.map(|(kind, count)| (format!("{kind}{LOST}"), *count));
        for counts in super::summaries(lost) {
            push("counters", &|line| {
                // Serialising a `Value` into a `Vec` cannot fail.
                let _ = line.members(&counts);
            })?;
        }
        Some(lines)
    }

    /// Whether the next line is the first of a segment that follows
    /// another.
    fn opens_a_segment(&self, repair: &Repair) -> bool {
        repair.bytes == 0 && self.since_seq > 1
    }
}

/// The journal's file as its last whole line left it.
pub(super) struct Repair {
    pub(super) file: File,
    pub(super) path: PathBuf,
    pub(super) previous: PathBuf,
    /// The bytes of its whole lines: what follows them is part of a line.
    pub(super) bytes: usize,
    pub(super) max_bytes: usize,
    /// Whether the segment before this one is at `previous`, whole.
    pub(super) kept: bool,
    #[cfg(test)]
    pub(super) faults: Arc<std::sync::Mutex<faults::Faults>>,
}

impl Repair {
    /// Leaves the file ready for its next line, with room for more.
    fn make_ready(&mut self) -> io::Result<()> {
        if !self.goes_on()? {
            self.renew()?;
        }
        // Held already, unless this file was just created.
        self.file
            .try_lock()
            .map_err(|_| io::Error::from(io::ErrorKind::WouldBlock))?;
        self.cut()?;
        self.reserve()
    }

    /// Whether this segment goes on: the path still names it, it still
    /// holds the lines written to it, and it is not full.
    fn goes_on(&self) -> io::Result<bool> {
        let full = self.bytes != 0 && self.bytes.saturating_add(RESUME_BYTES) > self.max_bytes;
        Ok(!full && self.is_at(&self.path)? && self.holds_its_lines()?)
    }

    /// Whether the open file is at least as long as the lines written to it.
    fn holds_its_lines(&self) -> io::Result<bool> {
        Ok(self.file.metadata()?.len() >= u64::try_from(self.bytes).unwrap_or(u64::MAX))
    }

    /// Whether `path` names the open file.
    fn is_at(&self, path: &Path) -> io::Result<bool> {
        let there = match std::fs::symlink_metadata(path) {
            Ok(there) => there,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        let own = self.file.metadata()?;
        Ok((there.dev(), there.ino()) == (own.dev(), own.ino()))
    }

    /// Opens the next segment, whatever the path names becoming the
    /// previous one. A change of segment that stopped after its first step
    /// has left nothing at the path.
    fn renew(&mut self) -> io::Result<()> {
        let whole = self.holds_its_lines()?;
        let (here, moved) = (self.is_at(&self.path)?, self.is_at(&self.previous)?);
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Rename)?;
        let nothing = match std::fs::rename(&self.path, &self.previous) {
            Ok(()) => false,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => return Err(error),
        };
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Create)?;
        self.file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(FILE_MODE)
            .open(&self.path)?;
        self.bytes = 0;
        self.kept = whole && (here || (moved && nothing));
        Ok(())
    }

    /// Leaves whole lines alone in a file nobody shortened.
    fn leave_whole(&mut self) {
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

    /// Reserves [`ROOM`] past the last line, without a change of the file's
    /// size. A file system that cannot is asked by the write that follows.
    fn reserve(&self) -> io::Result<()> {
        #[cfg(test)]
        faults::injected(&self.faults, faults::Call::Reserve)?;
        #[cfg(target_os = "linux")]
        {
            use nix::errno::Errno;
            use nix::fcntl::{FallocateFlags, fallocate};
            let end = i64::try_from(self.bytes).unwrap_or(i64::MAX - ROOM);
            match fallocate(&self.file, FallocateFlags::FALLOC_FL_KEEP_SIZE, end, ROOM) {
                Ok(()) | Err(Errno::EOPNOTSUPP | Errno::ENOSYS) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn append(&mut self, lines: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        {
            faults::append(&self.faults, &mut self.file, lines)
        }
        #[cfg(not(test))]
        io::Write::write_all(&mut self.file, lines)
    }
}

impl Outputs {
    /// The file has just refused the record of `kind`, whose line is
    /// `line`, or the change of segment before it, `line` being empty: the
    /// record goes on to the other destinations, which are then warned. A
    /// run's last record is withheld until after the warning.
    pub(super) fn suspend(
        &self,
        log: &mut Log,
        line: &mut Vec<u8>,
        time: Option<u64>,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        last: Option<&Cell<u64>>,
    ) -> io::Result<()> {
        if line.is_empty() {
            // The segment's marker alone took a number.
            log.count_lost("log_rotated");
            if last.is_none() {
                self.write_suspended(log, line, time, kind, fields, None)?;
            }
        } else {
            log.count_lost(kind);
            if last.is_none() {
                super::offer(&self.sinks, kind, line);
            }
        }
        self.warn(log)?;
        if let Some(lost) = last {
            lost.set(log.lost);
            self.write_suspended(log, line, self.time(), kind, fields, last)?;
        }
        if let Some(file) = &self.file {
            file.changed.notify_all();
        }
        Ok(())
    }

    /// A record of a run that goes on without its file.
    pub(super) fn write_suspended(
        &self,
        log: &mut Log,
        line: &mut Vec<u8>,
        time: Option<u64>,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        last: Option<&Cell<u64>>,
    ) -> io::Result<()> {
        Events::write_without_file(log, line, time, kind, fields)?;
        log.count_lost(kind);
        if last.is_none() {
            super::offer(&self.sinks, kind, line);
        } else {
            self.offer_own(log, kind, line);
        }
        Ok(())
    }

    /// Tells the other destinations that the file is suspended.
    fn warn(&self, log: &mut Log) -> io::Result<()> {
        let (seq, time) = (log.next_seq()?, self.time());
        let State::Suspended(suspension) = &log.state else {
            return Ok(());
        };
        let mut line = Vec::new();
        event_bytes(&mut line, seq, time, ANNOUNCED, log.pid, &|line| {
            line.object("details", |details| {
                details.str("cause", &suspension.cause);
                details.u64_text("dropped", suspension.dropped);
                details.str("sink", "file");
                details.str("state", "suspended");
                details.str("step", suspension.step);
            });
        });
        log.seq = seq;
        log.count_lost(ANNOUNCED);
        self.offer_own(log, ANNOUNCED, &line);
        Ok(())
    }

    /// Writes to the file made ready by `repair` what it lacks, and resumes
    /// its writes, under the journal's lock. The other destinations receive
    /// these lines too. Hands `repair` back when the file refuses them: it is
    /// then cut before anything else is written, and their numbers are still
    /// free.
    fn resume(&self, log: &mut Log, mut repair: Repair) -> Result<(), Repair> {
        let State::Suspended(suspension) = &log.state else {
            return Err(repair);
        };
        let opens_a_segment = suspension.opens_a_segment(&repair);
        let Some(lines) = suspension.resuming_lines(log, &repair, self.time()) else {
            return Err(repair);
        };
        let written = lines.iter().map(|(_, line)| line.as_slice());
        let written = written.collect::<Vec<_>>().concat();
        if repair.append(&written).is_err() {
            return Err(repair);
        }
        if opens_a_segment {
            log.first_seq = log.seq + 1;
        }
        log.seq += lines.len() as u64;
        log.bytes = repair.bytes + written.len();
        log.file = Some(repair.file);
        log.state = State::Writing;
        for (kind, line) in &lines {
            self.offer_own(log, kind, line);
        }
        Ok(())
    }

    /// Hands a line about the journal itself to the other destinations, or
    /// to standard error in a run without any: a sink of its own, opened at
    /// the first of them, takes it without making the caller wait.
    fn offer_own(&self, log: &mut Log, kind: &str, line: &[u8]) {
        super::offer(&self.sinks, kind, line);
        #[cfg(not(all(loom, test)))]
        if self.sinks.is_empty() && log.stderr.is_none() {
            log.stderr = Sink::spawn(sink::Target::Stderr).ok();
        }
        if let Some(stderr) = &log.stderr {
            stderr.offer(sink::severity(kind), line.to_vec());
        }
    }
}

/// One try of a suspended file, which holds the lock only to take the file
/// and to resume its writes or give it back.
pub(super) fn try_file(file: &JournalFile, out: &Weak<Outputs>) {
    let taken = file.lock().ok().and_then(|mut log| {
        let suspension = log.suspension_mut()?;
        suspension.repair.take()
    });
    let Some(mut repair) = taken else { return };
    if repair.make_ready().is_ok() {
        // Dropped after the lock's guard: it can be the last.
        let out = out.upgrade();
        let Ok(mut log) = file.lock() else { return };
        // Nothing follows a run's last record.
        let resumed = match &out {
            Some(out) if !log.closing => out.resume(&mut log, repair),
            _ => Err(repair),
        };
        file.changed.notify_all();
        match resumed {
            Ok(()) => return,
            Err(refused) => repair = refused,
        }
        drop(log);
        // No part of a refused line stays in the file, should the run end
        // before the next try.
        repair.leave_whole();
    }
    let Ok(mut log) = file.lock() else { return };
    if let Some(suspension) = log.suspension_mut() {
        suspension.repair = Some(repair);
        suspension.tries += 1;
        suspension.now = false;
    }
    file.changed.notify_all();
}

/// Asks the journal's thread for one more try of a suspended file, now, and
/// waits for its end, [`CLOSE_WAIT`] at most: at the stop.
pub(super) fn try_now(file: &JournalFile) {
    let deadline = Instant::now() + CLOSE_WAIT;
    let Ok(mut log) = file.lock() else { return };
    let Some(suspension) = log.suspension_mut() else {
        return;
    };
    suspension.now = true;
    let tries = suspension.tries;
    file.changed.notify_all();
    while log
        .suspension_mut()
        .is_some_and(|suspension| suspension.tries == tries)
    {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let Ok((waited, _)) = file.changed.wait_timeout(log, left) else {
            return;
        };
        log = waited;
    }
}

/// The journal's thread, which sleeps until its file refuses a line. Ended
/// when the last clone of the journal is dropped.
pub(super) struct Attendant {
    file: Arc<JournalFile>,
    /// Disconnected when the thread has ended. Behind a lock only to make
    /// the journal `Sync`: the drop alone reads it.
    done: std::sync::Mutex<Receiver<()>>,
}

impl Attendant {
    pub(super) fn spawn(file: Arc<JournalFile>, out: Weak<Outputs>) -> io::Result<Self> {
        let (done_tx, done) = channel::<()>();
        let attended = file.clone();
        std::thread::Builder::new()
            .name("mqttiumd-log-file".to_owned())
            .spawn(move || {
                // Dropped when the thread ends: the drop sees the end.
                let _done = done_tx;
                attend(&attended, &out);
            })?;
        Ok(Self {
            file,
            done: std::sync::Mutex::new(done),
        })
    }
}

impl Drop for Attendant {
    fn drop(&mut self) {
        if let Ok(mut log) = self.file.lock() {
            log.closing = true;
        }
        self.file.changed.notify_all();
        // A try that a failed medium holds delays the exit by this much at
        // most.
        if let Ok(done) = self.done.get_mut() {
            let _ = done.recv_timeout(CLOSE_WAIT);
        }
    }
}

/// The thread's loop: a try [`RETRY_INTERVAL`] after the refusal, after the
/// last try, or when one is asked for.
fn attend(file: &JournalFile, out: &Weak<Outputs>) {
    let Ok(mut log) = file.lock() else { return };
    let mut due = None;
    while !log.closing {
        let Some(suspension) = log.suspension_mut() else {
            due = None;
            let Ok(waited) = file.changed.wait(log) else {
                return;
            };
            log = waited;
            continue;
        };
        let now = Instant::now();
        let left = due
            .get_or_insert(now + RETRY_INTERVAL)
            .saturating_duration_since(now);
        if suspension.now || left.is_zero() {
            due = None;
            drop(log);
            try_file(file, out);
            let Ok(locked) = file.lock() else { return };
            log = locked;
        } else {
            let Ok((waited, _)) = file.changed.wait_timeout(log, left) else {
                return;
            };
            log = waited;
        }
    }
    // Nothing more is written: the file ends with a whole line.
    let repair = log
        .suspension_mut()
        .and_then(|suspension| suspension.repair.take());
    drop(log);
    if let Some(mut repair) = repair {
        repair.leave_whole();
    }
}
