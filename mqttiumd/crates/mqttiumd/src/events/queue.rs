//! The journal's file at the levels that do not owe every record
//! ([`Level::owes_every_record`](super::Level::owes_every_record)): a
//! bounded queue of lines, and one thread that writes them.
//!
//! A thread that emits a record gives it its number and adds its line to the
//! queue, in one step under the journal's lock: the queue holds the lines in
//! the order of their numbers. It never waits for the file. The journal's
//! own thread ([`Writer`]) takes every line that waits, releases the lock
//! and writes them in one call. It alone writes the file, syncs it and
//! changes its segment.
//!
//! A file can refuse a line: a full disk or quota, a failing medium, a
//! change of segment that fails. Its lines then stay with the thread, which
//! makes the file ready ([`Segment::make_ready`]) and tries again once per
//! [`RETRY_INTERVAL`]. A file can also neither take a line nor refuse it.
//! In both cases the lines wait until the queue has no room. From the first
//! line without room on, the file lacks every line, counted by kind
//! ([`Suspension`]), until the queue has room again; the next line then says
//! how many are missing. The numbers a file lacks are therefore exactly
//! those it says it lacks. The other destinations receive every record, and
//! are told when a suspension begins and when it ends.
//!
//! A program that rotates logs moves the file, then asks for its path to be
//! opened again. The thread does it before it writes the lines that wait:
//! no line added after that goes to the file that was moved.
use super::segment::Segment;
use super::sink::{self, CLOSE_WAIT};
use super::{
    JournalFile, Line, Log, MAX_TIMED_RECORD, Outputs, REOPEN_FAILED, cause_of, event_bytes, offer,
    reopen_failed,
};
use crate::sync::MutexGuard;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::io;
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

#[cfg(all(loom, test))]
mod loom_tests;
#[cfg(all(test, not(loom)))]
mod tests;

/// The default room of the queue, in bytes (`mqttiumd_events_queue_bytes`).
pub(crate) const QUEUE_BYTES: usize = 1 << 20;
/// The shortest time between two tries of a file that refuses its lines.
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// The capacity of a buffer of lines, from the start and once they are
/// written: a thread that adds a line allocates when more than this waits.
const KEPT_BYTES: usize = 64 * 1024;
/// The kind of the records about a suspended file.
const ANNOUNCED: &str = "events_dropped";
/// Follows the kind of the lines the file lacks in the counts by kind.
const LOST: &str = "_lost";
/// The cause of a suspension that no refusal began.
const QUEUE_FULL: &str = "queue_full";
/// The step of the file's thread that a suspension names.
const APPEND: &str = "append";
const ROTATION: &str = "rotation";

/// Whole lines, in the order of their numbers.
struct Lines {
    bytes: Vec<u8>,
    count: u64,
    /// Where the next segment begins, when it begins among these lines.
    turn: Option<usize>,
    /// Whether the file is synced once it has them.
    sync: bool,
    /// Whether the file's path is opened again before them.
    reopen: bool,
}

impl Lines {
    fn new() -> Self {
        Self {
            bytes: Vec::with_capacity(KEPT_BYTES),
            count: 0,
            turn: None,
            sync: false,
            reopen: false,
        }
    }

    fn clear(&mut self) {
        if self.bytes.capacity() > KEPT_BYTES {
            self.bytes = Vec::with_capacity(KEPT_BYTES);
        }
        self.bytes.clear();
        self.count = 0;
        self.turn = None;
        self.sync = false;
        self.reopen = false;
    }
}

/// How far the run is, for its file.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    /// Lines enter the queue as long as it has room.
    Serving,
    /// The run stops: its few last lines enter whatever the room.
    Stopping,
    /// The thread ends once it has written the lines that wait, or at the
    /// first the file refuses.
    Ending,
    /// The run's last line is written, or the file was given up: it takes
    /// no more lines.
    Over,
}

/// The lines the file does not have yet, and what its thread waits on.
pub(super) struct Queue {
    /// The file, until the thread takes it.
    segment: Option<Segment>,
    waiting: Lines,
    /// Of the lines the thread took, the bytes and the number of those the
    /// file does not have yet.
    taken: (usize, u64),
    /// The thread is in its calls on the file, which may have more of those
    /// lines than it knows.
    writing: bool,
    suspension: Option<Box<Suspension>>,
    phase: Phase,
    /// The times the file refused a call.
    refusals: u64,
    /// The next try of a file that refuses its lines is asked for now.
    now: bool,
    /// The thread sleeps until a line is added.
    idle: bool,
}

/// What a wait for the file came to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Wait {
    /// It has every line.
    Written,
    /// It refused one.
    Refused,
    /// It neither took nor refused them in the time given.
    Stalled,
}

impl Queue {
    pub(super) fn new(segment: Segment) -> Self {
        Self {
            segment: Some(segment),
            waiting: Lines::new(),
            taken: (0, 0),
            writing: false,
            suspension: None,
            phase: Phase::Serving,
            refusals: 0,
            now: false,
            idle: false,
        }
    }

    /// Whether `bytes` more enter the queue, which has `room` in all. Once a
    /// line did not, none does before the line that says how many are
    /// missing.
    fn takes(&self, bytes: usize, room: usize) -> bool {
        let lacks = self.suspension.as_ref().is_some_and(|it| it.dropped > 0);
        match self.phase {
            _ if lacks => false,
            Phase::Serving => self.waiting.bytes.len() + self.taken.0 + bytes <= room,
            Phase::Stopping | Phase::Ending => true,
            Phase::Over => false,
        }
    }

    fn push(&mut self, line: &[u8]) {
        self.waiting.bytes.extend_from_slice(line);
        self.waiting.count += 1;
    }

    /// Syncs the file once it has the lines that wait.
    pub(super) fn sync(&mut self) {
        self.waiting.sync = true;
    }

    /// Opens the file's path again before the lines that wait
    /// ([`Segment::reopen`]).
    pub(super) fn reopen(&mut self) {
        self.waiting.reopen = true;
    }

    /// The lines the file does not have yet.
    fn lines(&self) -> u64 {
        self.waiting.count + self.taken.1
    }

    /// Whether the file has every line, and those that tell of what it
    /// refused.
    fn is_settled(&self) -> bool {
        self.lines() == 0 && self.suspension.is_none()
    }
}

/// What a file that refuses its lines, or takes none, lacks.
struct Suspension {
    /// When the first line was refused, or found no room.
    began: Instant,
    /// How many lines the file lacks, and by kind.
    dropped: u64,
    kinds: BTreeMap<String, u64>,
    /// What began it, and the step that failed.
    cause: String,
    step: &'static str,
}

impl Suspension {
    fn new(cause: String, step: &'static str) -> Box<Self> {
        Box::new(Self {
            began: Instant::now(),
            dropped: 0,
            kinds: BTreeMap::new(),
            cause,
            step,
        })
    }

    fn refused(step: &'static str, error: &io::Error) -> Box<Self> {
        Self::new(cause_of(error), step)
    }
}

/// The lines emitted that a run leaves outside its file.
#[derive(Clone, Copy, Default)]
pub(super) struct Missing {
    /// Those it lacks.
    pub(super) lost: u64,
    /// Those it may still have: their write had neither ended nor failed.
    pub(super) unconfirmed: u64,
}

/// Who receives a record besides the file.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Others {
    /// The other destinations.
    All,
    /// The same, or standard error in a run without any: a record about the
    /// file itself.
    OrStderr,
    /// Nobody yet.
    Later,
}

impl Log {
    fn queue(&mut self) -> io::Result<&mut Queue> {
        self.queue_mut()
            .ok_or_else(|| io::Error::other("event file without a queue"))
    }

    /// The lines the file does not have yet are given up: it takes no more.
    fn give_up(&mut self) -> Missing {
        let mut unconfirmed = 0;
        if let Some(queue) = self.queue_mut()
            && queue.phase != Phase::Over
        {
            let lines = queue.lines();
            if queue.writing {
                unconfirmed = queue.taken.1;
            }
            queue.waiting.clear();
            queue.suspension = None;
            queue.phase = Phase::Over;
            self.lost = self.lost.saturating_add(lines - unconfirmed);
        }
        Missing {
            lost: self.lost,
            unconfirmed,
        }
    }
}

impl Outputs {
    /// Gives the record of `kind` the next number, adds its line to the
    /// queue if it has room, and hands it to the `others`. The marker of a
    /// new segment comes before the record that finds the segment full, and
    /// takes the same time.
    pub(super) fn add(
        &self,
        log: &mut Log,
        line: &mut Vec<u8>,
        time: Option<u64>,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        others: Others,
    ) -> io::Result<()> {
        let mut seq = log.next_seq()?;
        event_bytes(line, seq, time, kind, log.pid, fields);
        let turns = log.segment_is_full(line.len()) && log.queue()?.waiting.turn.is_none();
        let marker = if turns { MAX_TIMED_RECORD } else { 0 };
        let room = log.queue_bytes;
        let entered = log.queue()?.takes(line.len() + marker, room);
        if entered && turns {
            let next = seq
                .checked_add(1)
                .ok_or_else(|| io::Error::other("event counter"))?;
            log.rotation_marker(line, time, seq);
            offer(&self.sinks, "log_rotated", line);
            log.begin_segment(seq, line.len());
            let queue = log.queue()?;
            queue.waiting.turn = Some(queue.waiting.bytes.len());
            queue.push(line);
            queue.sync();
            seq = next;
            event_bytes(line, seq, time, kind, log.pid, fields);
        }
        log.seq = seq;
        match others {
            Others::All => offer(&self.sinks, kind, line),
            Others::OrStderr => self.offer_or_stderr(log, kind, line),
            Others::Later => {}
        }
        if !entered {
            return self.lack(log, kind);
        }
        log.bytes += line.len();
        let queue = log.queue()?;
        queue.push(line);
        if std::mem::take(&mut queue.idle)
            && let Some(file) = &self.file
        {
            file.changed.notify_all();
        }
        Ok(())
    }

    /// One more line the file lacks. The first of a suspension that no
    /// refusal began warns the other destinations.
    fn lack(&self, log: &mut Log, kind: &str) -> io::Result<()> {
        log.lost = log.lost.saturating_add(1);
        let queue = log.queue()?;
        if queue.phase == Phase::Over {
            return Ok(());
        }
        let begins = queue.suspension.is_none();
        let suspension = queue
            .suspension
            .get_or_insert_with(|| Suspension::new(QUEUE_FULL.to_owned(), APPEND));
        suspension.dropped = suspension.dropped.saturating_add(1);
        super::count(&mut suspension.kinds, kind);
        if begins { self.warn(log) } else { Ok(()) }
    }

    /// Tells the other destinations that the file is suspended.
    fn warn(&self, log: &mut Log) -> io::Result<()> {
        let Some(suspension) = &log.queue()?.suspension else {
            return Ok(());
        };
        let (cause, step) = (suspension.cause.clone(), suspension.step);
        let dropped = suspension.dropped;
        self.add(
            log,
            &mut Vec::new(),
            self.time(),
            ANNOUNCED,
            &|line| {
                line.object("details", |details| {
                    details.str("cause", &cause);
                    details.u64_text("dropped", dropped);
                    details.str("sink", "file");
                    details.str("state", "suspended");
                    details.str("step", step);
                });
            },
            Others::OrStderr,
        )
    }

    /// Ends the suspension: the next lines say what the file lacks, then its
    /// counts by kind.
    fn resume(&self, log: &mut Log) -> io::Result<()> {
        let Some(suspension) = log.queue()?.suspension.take() else {
            return Ok(());
        };
        let since_seq = log.next_seq()?.saturating_sub(suspension.dropped);
        let since_ms = suspension.began.elapsed().as_millis();
        let since_ms = u32::try_from(since_ms).unwrap_or(u32::MAX);
        let mut own = |kind: &str, fields: &dyn Fn(&mut Line<'_>)| {
            let line = &mut Vec::new();
            self.add(log, line, self.time(), kind, fields, Others::OrStderr)
        };
        own(ANNOUNCED, &|line| {
            line.object("details", |details| {
                details.str("cause", &suspension.cause);
                details.u64_text("dropped", suspension.dropped);
                details.u64("since_ms", since_ms.into());
                details.u64_text("since_seq", since_seq);
                details.str("sink", "file");
                details.str("state", "resumed");
                details.str("step", suspension.step);
            });
        })?;
        let kinds = suspension.kinds.iter();
        let lost = kinds.map(|(kind, count)| (format!("{kind}{LOST}"), *count));
        for counts in super::summaries(lost) {
            own("counters", &|line| {
                // Serialising a `Value` into a `Vec` cannot fail.
                let _ = line.members(&counts);
            })?;
        }
        Ok(())
    }

    /// The run's last record, once every other is written or counted: the
    /// other destinations receive it when the file has it. A file that does
    /// not take it, or has not taken an earlier one, is given up, and the
    /// record goes to them, or to standard error, with what is missing from
    /// the file: `missing` holds that before `fields` writes the members. It
    /// takes another number then, unless the file may still have it.
    pub(super) fn add_last(
        &self,
        file: &JournalFile,
        kind: &str,
        fields: &dyn Fn(&mut Line<'_>),
        missing: &Cell<Missing>,
    ) -> io::Result<()> {
        let poisoned = || io::Error::other("event lock");
        let mut log = file.lock().map_err(|_| poisoned())?;
        let (line, time) = (&mut Vec::new(), self.time());
        let mut given = None;
        if log.queue()?.is_settled() {
            missing.set(Missing {
                lost: log.lost,
                unconfirmed: 0,
            });
            self.add(&mut log, line, time, kind, fields, Others::Later)?;
            given = Some(log.seq);
            let (waited, wait) = file.wait(log, CLOSE_WAIT).ok_or_else(poisoned)?;
            log = waited;
            if wait == Wait::Written {
                log.queue()?.phase = Phase::Over;
                offer(&self.sinks, kind, line);
                return Ok(());
            }
        }
        missing.set(log.give_up());
        file.changed.notify_all();
        match given {
            Some(seq) if missing.get().unconfirmed != 0 => {
                event_bytes(line, seq, time, kind, log.pid, fields);
                self.offer_or_stderr(&mut log, kind, line);
                Ok(())
            }
            _ => self.add(&mut log, line, self.time(), kind, fields, Others::OrStderr),
        }
    }

    /// Hands a line about the journal itself to the other destinations, or
    /// to standard error in a run without any: a sink of its own, opened at
    /// the first of them, takes it without making the caller wait.
    fn offer_or_stderr(&self, log: &mut Log, kind: &str, line: &[u8]) {
        offer(&self.sinks, kind, line);
        #[cfg(not(all(loom, test)))]
        if self.sinks.iter().all(sink::Sink::is_for_topics) && log.stderr.is_none() {
            log.stderr = sink::Sink::spawn(sink::Target::Stderr).ok();
        }
        if let Some(stderr) = &log.stderr {
            stderr.offer(sink::severity(kind), line.to_vec());
        }
    }
}

impl JournalFile {
    /// Waits, `within` at most, until the file has every line, or refuses
    /// one more. None when a thread died with the lock.
    fn wait<'a>(
        &self,
        mut log: MutexGuard<'a, Log>,
        within: Duration,
    ) -> Option<(MutexGuard<'a, Log>, Wait)> {
        let deadline = Instant::now() + within;
        let refusals = log.queue_mut().map_or(0, |queue| queue.refusals);
        loop {
            match log.queue_mut() {
                Some(queue) if !queue.is_settled() => {
                    if queue.refusals != refusals {
                        return Some((log, Wait::Refused));
                    }
                }
                _ => return Some((log, Wait::Written)),
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Some((log, Wait::Stalled));
            }
            log = self.changed.wait_timeout(log, left).ok()?.0;
        }
    }

    /// Waits until the file has every line, or refuses one: for as long as
    /// it does neither.
    pub(super) fn wait_for_the_file(&self, mut log: MutexGuard<'_, Log>) {
        while let Some((waited, Wait::Stalled)) = self.wait(log, CLOSE_WAIT) {
            log = waited;
        }
    }

    /// Waits until the file has every line.
    #[cfg(test)]
    pub(super) fn written_for_test(&self) {
        let waited = self.wait(self.lock().unwrap(), Duration::from_secs(60));
        assert!(
            waited.is_some_and(|(_, wait)| wait == Wait::Written),
            "the journal's file has every line"
        );
    }

    /// Waits, [`CLOSE_WAIT`] at most, until the file has every line, or
    /// refuses one.
    pub(super) fn wait_a_moment(&self) {
        if let Ok(log) = self.lock() {
            self.wait(log, CLOSE_WAIT);
        }
    }

    /// The run stops: a file that refuses its lines is tried once more, now,
    /// and what it lacks is announced. Waits for it as
    /// [`Self::wait_a_moment`].
    pub(super) fn settle(&self) {
        let Ok(mut log) = self.lock() else { return };
        let Some(queue) = log.queue_mut() else { return };
        if queue.phase == Phase::Over {
            return;
        }
        queue.phase = queue.phase.max(Phase::Stopping);
        queue.now = true;
        self.changed.notify_all();
        self.wait(log, CLOSE_WAIT);
    }

    /// The run returns, however it ended: [`Self::settle`], then no other
    /// wait for a file that does not take its lines.
    pub(super) fn finish(&self) {
        self.settle();
        let Ok(mut log) = self.lock() else { return };
        if log.queue_mut().is_some_and(|queue| !queue.is_settled()) {
            log.give_up();
            self.changed.notify_all();
        }
    }

    /// No line comes any more: the thread ends once it has written those
    /// that wait. Whether they were given up while it was in a call.
    fn close(&self) -> bool {
        let mut given_up = false;
        if let Ok(mut log) = self.lock()
            && let Some(queue) = log.queue_mut()
        {
            given_up = queue.phase == Phase::Over && queue.lines() != 0;
            queue.phase = queue.phase.max(Phase::Ending);
        }
        self.changed.notify_all();
        given_up
    }
}

/// The journal's thread: the file, and the lines it took to write to it.
pub(super) struct Writer {
    journal: Arc<JournalFile>,
    out: Weak<Outputs>,
    segment: Segment,
    lines: Lines,
    /// The bytes of `lines` the file has.
    done: usize,
    /// The file refused the last call: it is made ready before the next.
    refused: bool,
}

impl Writer {
    /// None for a file that has no queue, or whose thread runs already.
    pub(super) fn new(journal: &Arc<JournalFile>, out: &Arc<Outputs>) -> Option<Self> {
        let segment = journal.lock().ok()?.queue_mut()?.segment.take()?;
        Some(Self {
            journal: journal.clone(),
            out: Arc::downgrade(out),
            segment,
            lines: Lines::new(),
            done: 0,
            refused: false,
        })
    }

    fn run(mut self) {
        while self.take() && self.write() {}
    }

    /// Takes every line that waits, once there is one or the path is to be
    /// opened again. False at the end.
    fn take(&mut self) -> bool {
        let Ok(mut log) = self.journal.lock() else {
            return false;
        };
        loop {
            let Some(queue) = log.queue_mut() else {
                return false;
            };
            queue.idle = false;
            if queue.waiting.count != 0 || queue.waiting.reopen {
                std::mem::swap(&mut self.lines, &mut queue.waiting);
                queue.taken = (self.lines.bytes.len(), self.lines.count);
                queue.writing = true;
                self.done = 0;
                return true;
            }
            if queue.phase >= Phase::Ending {
                return false;
            }
            queue.idle = true;
            let Ok(waited) = self.journal.changed.wait(log) else {
                return false;
            };
            log = waited;
        }
    }

    /// Writes the lines taken, however often the file refuses them. False
    /// when the run ended first.
    fn write(&mut self) -> bool {
        while let Err((step, error)) = self.attempt() {
            if !self.wait_after(step, &error) {
                return false;
            }
        }
        self.lines.clear();
        // Dropped after the lock's guard: it can be the last.
        let out = self.out.upgrade();
        let Ok(mut log) = self.journal.lock() else {
            return false;
        };
        let half = log.queue_bytes / 2;
        let Some(queue) = log.queue_mut() else {
            return false;
        };
        queue.taken = (0, 0);
        queue.writing = false;
        // Half the room at least: a file that is just as fast as its lines
        // come does not go from one suspension to the next.
        let resumes = queue.suspension.is_some()
            && (queue.phase != Phase::Serving || queue.waiting.bytes.len() <= half);
        if resumes && let Some(out) = &out {
            // No number is left: the records themselves fail and say so.
            let _ = out.resume(&mut log);
        }
        self.journal.changed.notify_all();
        true
    }

    /// Writes what the file does not have yet of the lines taken, and
    /// changes the segment where they say so.
    fn attempt(&mut self) -> Result<(), (&'static str, io::Error)> {
        let append = |error| (APPEND, error);
        if std::mem::take(&mut self.lines.reopen) {
            match self.segment.reopen() {
                Ok(true) => self.renewed(),
                Ok(false) => {}
                Err(error) => self.tell_reopen_failed(&error),
            }
        }
        if self.refused {
            // A change of segment leaves the file it ends as it is.
            if self.lines.turn != Some(self.done) {
                let left = self.lines.bytes.len() - self.done;
                if self.segment.make_ready(left).map_err(append)? {
                    self.renewed();
                }
            }
            self.refused = false;
        }
        if let Some(turn) = self.lines.turn {
            self.append(turn).map_err(append)?;
            self.segment.rotate().map_err(|error| (ROTATION, error))?;
            self.lines.turn = None;
        }
        self.append(self.lines.bytes.len()).map_err(append)?;
        if self.lines.sync {
            self.segment.sync().map_err(append)?;
            self.lines.sync = false;
        }
        Ok(())
    }

    /// Writes the lines taken up to `end`.
    fn append(&mut self, end: usize) -> io::Result<()> {
        if self.done == end {
            return Ok(());
        }
        let before = self.segment.bytes();
        let written = self.segment.append(&self.lines.bytes[self.done..end]);
        self.done += self.segment.bytes() - before;
        written
    }

    /// The file refused a call at `step`: no part of a line stays in it, the
    /// other destinations are told once, and the next try is due
    /// [`RETRY_INTERVAL`] later or when one is asked for. False when the run
    /// ends first.
    fn wait_after(&mut self, step: &'static str, error: &io::Error) -> bool {
        self.refused = true;
        self.segment.leave_whole();
        let left = &self.lines.bytes[self.done..];
        let count = left.iter().map(|byte| u64::from(*byte == b'\n')).sum();
        let left = (left.len(), count);
        // Dropped after the lock's guard: it can be the last.
        let out = self.out.upgrade();
        let Ok(mut log) = self.journal.lock() else {
            return false;
        };
        let Some(queue) = log.queue_mut() else {
            return false;
        };
        queue.taken = left;
        queue.writing = false;
        queue.refusals += 1;
        queue.now = false;
        if queue.phase != Phase::Over && queue.suspension.is_none() {
            queue.suspension = Some(Suspension::refused(step, error));
            if let Some(out) = &out {
                // As above.
                let _ = out.warn(&mut log);
            }
        }
        self.journal.changed.notify_all();
        let due = Instant::now() + RETRY_INTERVAL;
        loop {
            let Some(queue) = log.queue_mut() else {
                return false;
            };
            if queue.phase >= Phase::Ending {
                return false;
            }
            let left = due.saturating_duration_since(Instant::now());
            if queue.now || left.is_zero() {
                queue.writing = true;
                return true;
            }
            let Ok((waited, _)) = self.journal.changed.wait_timeout(log, left) else {
                return false;
            };
            log = waited;
        }
    }

    /// The path could not be opened again: the open file has the record of
    /// it, and the next lines.
    fn tell_reopen_failed(&self, error: &io::Error) {
        // Dropped after the lock's guard: it can be the last.
        let out = self.out.upgrade();
        if let Some(out) = &out
            && let Ok(mut log) = self.journal.lock()
        {
            let (kind, fields) = (REOPEN_FAILED, reopen_failed(error));
            let (mut line, others) = (Vec::new(), Others::OrStderr);
            // No number is left: the records themselves fail and say so.
            let _ = out.add(&mut log, &mut line, out.time(), kind, &fields, others);
        }
    }

    /// Another file was opened at the path because the open one was moved,
    /// removed, replaced or shortened: the segment begins at the next line
    /// it is given, as the marker of the segment after it will say. A change
    /// of segment that waits among the lines was that of the file left, and
    /// is made.
    fn renewed(&mut self) {
        self.lines.turn = None;
        let Ok(mut log) = self.journal.lock() else {
            return;
        };
        let next = log.seq.saturating_add(1);
        let Some(queue) = log.queue_mut() else {
            return;
        };
        queue.waiting.turn = None;
        let lines = [
            &self.lines.bytes[self.done..],
            queue.waiting.bytes.as_slice(),
        ];
        let bytes = lines.iter().map(|lines| lines.len()).sum();
        let first = lines.into_iter().find_map(number_of_first);
        log.begins(first.unwrap_or(next), bytes);
    }
}

/// The number of the first of `lines`.
fn number_of_first(lines: &[u8]) -> Option<u64> {
    let line = lines.split(|byte| *byte == b'\n').next()?;
    let line: serde_json::Value = serde_json::from_slice(line).ok()?;
    line["seq"].as_str()?.parse().ok()
}

/// The running thread of a [`Writer`]. Ended when the last clone of the
/// journal is dropped, once it has written the lines that wait.
pub(super) struct Writing {
    journal: Arc<JournalFile>,
    /// Disconnected when the thread has ended. Behind a lock only to make
    /// the journal `Sync`: the drop alone reads it.
    done: std::sync::Mutex<Receiver<()>>,
}

impl Writing {
    pub(super) fn spawn(writer: Writer) -> io::Result<Self> {
        let journal = writer.journal.clone();
        let (done_tx, done) = channel::<()>();
        std::thread::Builder::new()
            .name("mqttiumd-log-file".to_owned())
            .spawn(move || {
                // Dropped when the thread ends: the drop sees the end.
                let _done = done_tx;
                writer.run();
            })?;
        Ok(Self {
            journal,
            done: std::sync::Mutex::new(done),
        })
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        let given_up = self.journal.close();
        // A file that neither takes nor refuses its lines delays the end by
        // this much at most, and once.
        if !given_up && let Ok(done) = self.done.get_mut() {
            let _ = done.recv_timeout(CLOSE_WAIT);
        }
        // A thread that was given up still holds the log, and may outlive the
        // process: what standard error was told last leaves now. The drop
        // waits for it, once the lock's guard is gone.
        let stderr = (self.journal.lock().ok()).and_then(|mut log| log.stderr.take());
        drop(stderr);
    }
}
