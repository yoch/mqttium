//! The journal's outputs other than its file: standard output, standard
//! error, the local syslog socket, and the topics under `$SYS/broker/log`
//! (`log_dest stdout|stderr|syslog|topic`).
//!
//! A record is handed to a bounded queue of [`QUEUE_LINES`] lines with a
//! `try_send`: the caller never waits for a reader, and asks for no
//! `sync_data`. One thread per sink drains the queue and writes each line.
//! A line that finds the queue full, or whose write fails, is dropped and
//! counted. The first line the queue accepts after drops shows that writes
//! resumed: the count becomes owed, and the journal announces it as one
//! `events_dropped` record, at most once per [`ANNOUNCE_INTERVAL`] per sink
//! (a reader that closed its end fails every write). A reader that never
//! reads therefore costs the broker one failed `try_send` per record.
//!
//! The topics have no thread: the coordinator, which gives their messages to
//! the clients, drains their queue ([`ForTopics`]).
use std::io::{self, Write};
use std::os::unix::net::UnixDatagram;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::signals::Request;
// Loom's atomics under `cfg(all(loom, test))` (ADR 0072).
use crate::sync::{AtomicU64, Ordering};

/// Lines a sink holds for its thread.
pub const QUEUE_LINES: usize = 4_096;
/// How long closing a sink waits for its thread to write what it holds:
/// the last records of a run reach a reader that reads, and a reader that
/// does not read delays the exit by this much at most.
pub const CLOSE_WAIT: Duration = Duration::from_secs(1);
/// The shortest time between two announcements of one sink's drops.
pub const ANNOUNCE_INTERVAL: Duration = Duration::from_secs(1);
/// The socket of the local syslog daemon.
pub const SYSLOG_SOCKET: &str = "/dev/log";
/// The syslog facility Mosquitto uses by default: `LOG_DAEMON`.
pub const FACILITY_DAEMON: u8 = 3;
/// `LOG_LOCAL0`: `log_facility N` selects `LOG_LOCAL0 + N`.
pub const FACILITY_LOCAL0: u8 = 16;
/// The tag every syslog record carries.
const SYSLOG_TAG: &str = "mqttiumd";

/// Where a sink writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Stdout,
    Stderr,
    /// One datagram per record to the syslog socket at `socket`, under
    /// `facility` (`LOG_DAEMON`, or `LOG_LOCAL0` to `LOG_LOCAL7`).
    Syslog {
        socket: PathBuf,
        facility: u8,
    },
    /// The clients that subscribe to `$SYS/broker/log/...`.
    Topic,
}

impl Target {
    /// The name `log_dest` gives this target.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
            Self::Syslog { .. } => "syslog",
            Self::Topic => "topic",
        }
    }

    /// `log_dest syslog` with `facility`, on the system's socket.
    #[must_use]
    pub fn syslog(facility: u8) -> Self {
        Self::Syslog {
            socket: PathBuf::from(SYSLOG_SOCKET),
            facility,
        }
    }
}

/// One queued record: its syslog severity and its line, newline included.
pub(crate) struct Queued {
    pub(crate) severity: u8,
    pub(crate) line: Vec<u8>,
}

/// The records of `log_dest topic`, for the coordinator.
pub(crate) struct ForTopics {
    pub(crate) lines: Receiver<Queued>,
    /// Raised once one is there.
    pub(crate) some: Request,
}

/// The counts a sink shares with its thread.
#[derive(Default)]
struct Counts {
    /// Dropped and not owed yet: writes have not resumed since.
    pending: AtomicU64,
    /// Dropped, writes resumed since, not announced yet.
    owed: AtomicU64,
    /// Dropped since the sink started.
    total: AtomicU64,
    /// The monotonic time before which no announcement is made.
    next_announce_ns: AtomicU64,
}

impl Counts {
    fn drop_one(&self) {
        self.pending.fetch_add(1, Ordering::Relaxed);
        self.total.fetch_add(1, Ordering::Relaxed);
    }

    /// Writes resumed: the drops pending become owed.
    fn resume(&self) {
        if self.pending.load(Ordering::Relaxed) != 0 {
            let resumed = self.pending.swap(0, Ordering::Relaxed);
            self.owed.fetch_add(resumed, Ordering::Relaxed);
        }
    }

    /// See `Sink::take_all_owed`.
    fn take_all_owed(&self) -> u64 {
        self.pending
            .swap(0, Ordering::Relaxed)
            .saturating_add(self.owed.swap(0, Ordering::Relaxed))
    }

    /// See `Sink::take_owed`.
    fn take_owed(&self, now_ns: u64) -> u64 {
        if self.owed.load(Ordering::Relaxed) == 0
            || now_ns < self.next_announce_ns.load(Ordering::Relaxed)
        {
            return 0;
        }
        let interval = u64::try_from(ANNOUNCE_INTERVAL.as_nanos()).unwrap_or(u64::MAX);
        self.next_announce_ns
            .store(now_ns.saturating_add(interval), Ordering::Relaxed);
        self.owed.swap(0, Ordering::Relaxed)
    }
}

/// A bounded, non-blocking output of the journal.
pub(crate) struct Sink {
    name: &'static str,
    sender: Option<SyncSender<Queued>>,
    counts: Arc<Counts>,
    /// Disconnected when the thread has written everything and ended.
    /// Behind a lock only to make the sink `Sync`: `close` alone reads it.
    done: Mutex<Receiver<()>>,
    /// Those of the topics: `ForTopics::some`.
    for_topics: Option<Request>,
}

impl Sink {
    /// Starts the thread of a sink writing to `target`.
    pub(crate) fn spawn(target: Target) -> io::Result<Self> {
        Self::spawn_output(target.name(), Output::new(target))
    }

    /// A sink writing to any byte stream (tests: a pipe).
    #[cfg(test)]
    pub(crate) fn to_writer(name: &'static str, writer: Box<dyn Write + Send>) -> io::Result<Self> {
        Self::spawn_output(name, Output::Stream(writer))
    }

    /// That of the topics, and what is given to it.
    pub(crate) fn for_topics() -> (Self, ForTopics) {
        let (sender, lines) = std::sync::mpsc::sync_channel(QUEUE_LINES);
        let some = Request::default();
        let sink = Self {
            name: Target::Topic.name(),
            sender: Some(sender),
            counts: Arc::default(),
            // It has no thread to wait for.
            done: Mutex::new(std::sync::mpsc::channel().1),
            for_topics: Some(some.clone()),
        };
        (sink, ForTopics { lines, some })
    }

    /// Whether only clients read it.
    pub(crate) fn is_for_topics(&self) -> bool {
        self.for_topics.is_some()
    }

    /// Whether the records of `kind` go there. The topics have those of the
    /// broker's life (`super::is_of_the_broker`): a message sent to a client
    /// that reads them would make another record otherwise, without end.
    pub(crate) fn takes(&self, kind: &str) -> bool {
        !self.is_for_topics() || super::is_of_the_broker(kind)
    }

    fn spawn_output(name: &'static str, mut output: Output) -> io::Result<Self> {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<Queued>(QUEUE_LINES);
        let (done_tx, done) = std::sync::mpsc::channel::<()>();
        let counts = Arc::new(Counts::default());
        let thread_counts = counts.clone();
        std::thread::Builder::new()
            .name(format!("mqttiumd-log-{name}"))
            .spawn(move || {
                // Dropped when the thread ends: `close` sees the end.
                let _done = done_tx;
                drain(&receiver, &mut output, &thread_counts);
            })?;
        Ok(Self {
            name,
            sender: Some(sender),
            counts,
            done: Mutex::new(done),
            for_topics: None,
        })
    }

    /// The name `log_dest` gives this sink.
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }

    /// Hands one line to the thread, or drops and counts it when the queue
    /// is full. Never waits.
    pub(crate) fn offer(&self, severity: u8, line: Vec<u8>) {
        let Some(sender) = &self.sender else {
            self.counts.drop_one();
            return;
        };
        match sender.try_send(Queued { severity, line }) {
            // The queue had room: the thread wrote since the drops.
            Ok(()) => {
                self.counts.resume();
                if let Some(some) = &self.for_topics {
                    some.raise();
                }
            }
            // The run has ended: nobody publishes the last records.
            Err(TrySendError::Disconnected(_)) if self.is_for_topics() => {}
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => self.counts.drop_one(),
        }
    }

    /// The drops to announce now, at `now_ns` on the monotonic clock, or 0:
    /// none owed, or the previous announcement was less than
    /// [`ANNOUNCE_INTERVAL`] ago.
    pub(crate) fn take_owed(&self, now_ns: u64) -> u64 {
        self.counts.take_owed(now_ns)
    }

    /// Tests: `dropped` records dropped and owed, as if writes had resumed.
    #[cfg(test)]
    pub(crate) fn owe_for_test(&self, dropped: u64) {
        self.counts.total.fetch_add(dropped, Ordering::Relaxed);
        self.counts.owed.fetch_add(dropped, Ordering::Relaxed);
    }

    /// Every drop not announced yet, whether writes resumed since or not,
    /// whatever the time since the last announcement: at the stop.
    pub(crate) fn take_all_owed(&self) -> u64 {
        self.counts.take_all_owed()
    }

    /// Records dropped and not announced yet (tests).
    #[cfg(test)]
    pub(crate) fn unannounced(&self) -> u64 {
        self.counts.pending.load(Ordering::Relaxed) + self.counts.owed.load(Ordering::Relaxed)
    }

    /// Records dropped since the sink started.
    pub(crate) fn dropped(&self) -> u64 {
        self.counts.total.load(Ordering::Relaxed)
    }

    /// Stops accepting lines and gives the thread `within` to write what it
    /// holds. Whether it finished in time.
    pub(crate) fn close(&mut self, within: Duration) -> bool {
        self.sender = None;
        let Ok(done) = self.done.get_mut() else {
            return false;
        };
        matches!(
            done.recv_timeout(within),
            Err(RecvTimeoutError::Disconnected) | Ok(())
        )
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        if self.sender.is_some() {
            self.close(CLOSE_WAIT);
        }
    }
}

/// The thread's loop: writes every line it receives, flushing whenever the
/// queue is empty, until the sender is gone.
fn drain(receiver: &Receiver<Queued>, output: &mut Output, counts: &Counts) {
    loop {
        let queued = match receiver.try_recv() {
            Ok(queued) => queued,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                output.flush();
                match receiver.recv() {
                    Ok(queued) => queued,
                    Err(_) => break,
                }
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
        };
        if output.write(queued.severity, &queued.line).is_err() {
            counts.drop_one();
        }
    }
    output.flush();
}

/// What the thread writes to.
enum Output {
    Stream(Box<dyn Write + Send>),
    Syslog(Syslog),
}

impl Output {
    fn new(target: Target) -> Self {
        match target {
            Target::Stdout => Self::Stream(Box::new(io::stdout())),
            Target::Stderr => Self::Stream(Box::new(io::stderr())),
            Target::Syslog { socket, facility } => Self::Syslog(Syslog::new(socket, facility)),
            Target::Topic => unreachable!("it has no thread"),
        }
    }

    fn write(&mut self, severity: u8, line: &[u8]) -> io::Result<()> {
        match self {
            Self::Stream(stream) => stream.write_all(line),
            Self::Syslog(syslog) => syslog.send(severity, line),
        }
    }

    fn flush(&mut self) {
        if let Self::Stream(stream) = self {
            let _ = stream.flush();
        }
    }
}

/// The syslog severities a record is sent with (RFC 5424 §6.2.1).
pub const SEVERITY_ERROR: u8 = 3;
pub const SEVERITY_WARNING: u8 = 4;
pub const SEVERITY_NOTICE: u8 = 5;
pub const SEVERITY_INFO: u8 = 6;

/// The severity of a record of `kind`, graded as Mosquitto grades its own
/// lines: faults are errors; refusals, failures and losses warnings; the
/// broker's own lifecycle notices; everything else information.
#[must_use]
pub fn severity(kind: &str) -> u8 {
    match kind {
        "core_fault" | "startup_or_runtime_refused" | "shutdown_incomplete" => SEVERITY_ERROR,
        "starting" | "ready" | "stopped" | "mosquitto_db_found" | "store_file_mode_tightened" => {
            SEVERITY_NOTICE
        }
        _ if kind.ends_with("_refused")
            || kind.ends_with("_failed")
            || kind.ends_with("_stalled")
            || kind.ends_with("_dropped")
            || kind.ends_with("_degraded")
            || kind.ends_with("_undecided")
            || kind.ends_with("_exhausted")
            || kind.ends_with("_warning") =>
        {
            SEVERITY_WARNING
        }
        _ => SEVERITY_INFO,
    }
}

/// The local syslog socket, connected on first use and again after a
/// failed send (the daemon restarted).
struct Syslog {
    path: PathBuf,
    facility: u8,
    pid: u32,
    socket: Option<UnixDatagram>,
    datagram: Vec<u8>,
}

impl Syslog {
    fn new(path: PathBuf, facility: u8) -> Self {
        Self {
            path,
            facility,
            pid: std::process::id(),
            socket: None,
            datagram: Vec::new(),
        }
    }

    /// `<PRI>mqttiumd[PID]: LINE`, the line without its newline: the form
    /// the C library's `syslog` sends, without the timestamp the daemon
    /// sets on reception.
    fn format(&mut self, severity: u8, line: &[u8]) {
        let priority = u16::from(self.facility) * 8 + u16::from(severity);
        self.datagram.clear();
        // Writing into a `Vec` cannot fail.
        let _ = write!(
            self.datagram,
            "<{priority}>{SYSLOG_TAG}[{pid}]: ",
            pid = self.pid
        );
        self.datagram
            .extend_from_slice(line.strip_suffix(b"\n").unwrap_or(line));
    }

    fn send(&mut self, severity: u8, line: &[u8]) -> io::Result<()> {
        self.format(severity, line);
        // A socket that fails is dropped and connected again once: the
        // daemon may have restarted.
        for _ in 0..2 {
            let socket = match self.socket.take() {
                Some(socket) => socket,
                None => {
                    let socket = UnixDatagram::unbound()?;
                    socket.connect(&self.path)?;
                    socket
                }
            };
            if socket.send(&self.datagram).is_ok() {
                self.socket = Some(socket);
                return Ok(());
            }
        }
        Err(io::Error::other("syslog send"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::time::Instant;

    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    const SECOND: u64 = 1_000_000_000;

    fn line(index: usize) -> Vec<u8> {
        format!("line {index}\n").into_bytes()
    }

    fn pipe_sink() -> (io::PipeReader, Sink) {
        let (reader, writer) = io::pipe().unwrap();
        let sink = Sink::to_writer("pipe", Box::new(writer)).unwrap();
        (reader, sink)
    }

    /// A pipe nobody reads: every offer returns at once, the lines beyond
    /// what the pipe and the queue hold are counted, nothing is owed while
    /// the reader stalls; once it reads, the next accepted line makes the
    /// whole count owed, and every kept line arrives whole and in order.
    #[test]
    fn stderr_sink_never_blocks() {
        let (mut reader, mut sink) = pipe_sink();
        // Far more than the pipe (64 KiB) and the queue together hold, and
        // on until the last offer is dropped: the thread may still have
        // been writing when the first lines ran out, and a last line the
        // queue accepted would have made every drop owed already, leaving
        // nothing for the reader's return to make owed.
        let mut offered = 0;
        let started = Instant::now();
        while offered < QUEUE_LINES * 20 || sink.counts.pending.load(Ordering::Relaxed) == 0 {
            sink.offer(SEVERITY_INFO, line(offered));
            offered += 1;
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "offers waited on the reader: {:?}",
            started.elapsed()
        );
        let dropped = sink.dropped();
        assert!(dropped > 0, "nothing dropped although nobody read");
        // Drops made before the pipe filled may be owed already: the
        // thread wrote after them.
        let early = sink.take_owed(SECOND);
        let reading = std::thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        // Writes resume: the next line is accepted once the queue has room.
        let deadline = Instant::now() + Duration::from_secs(30);
        while sink.counts.owed.load(Ordering::Relaxed) == 0 {
            assert!(Instant::now() < deadline, "writes never resumed");
            sink.offer(SEVERITY_INFO, line(offered));
            std::thread::sleep(Duration::from_millis(1));
        }
        let extra = sink.dropped() - dropped;
        assert_eq!(early + sink.take_owed(10 * SECOND), dropped + extra);
        assert_eq!(sink.take_owed(20 * SECOND), 0, "announced twice");
        assert!(
            sink.close(Duration::from_secs(30)),
            "the thread did not end"
        );
        let text = reading.join().unwrap();
        let indices: Vec<usize> = text
            .lines()
            .map(|line| line.strip_prefix("line ").unwrap().parse().unwrap())
            .collect();
        assert_eq!(indices[0], 0);
        assert!(
            indices[..indices.len() - 1]
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        );
        assert_eq!(indices.last(), Some(&offered));
        assert_eq!(
            indices.len() as u64 + dropped + extra,
            offered as u64 + 1 + extra
        );
    }

    /// Announcements of one sink are at least [`ANNOUNCE_INTERVAL`] apart;
    /// what is owed in between waits for the next one.
    #[test]
    fn announcements_are_rate_limited() {
        let (_reader, sink) = pipe_sink();
        sink.counts.owed.store(3, Ordering::Relaxed);
        assert_eq!(sink.take_owed(10 * SECOND), 3);
        sink.counts.owed.store(2, Ordering::Relaxed);
        assert_eq!(sink.take_owed(10 * SECOND + SECOND / 2), 0);
        assert_eq!(sink.take_owed(11 * SECOND), 2);
    }

    /// Closing a sink whose reader never reads returns within the bound.
    #[test]
    fn closing_a_stalled_sink_is_bounded() {
        let (reader, mut sink) = pipe_sink();
        // Lines of 1 KiB: far more than the pipe (up to 1 MiB) and the
        // queue hold.
        for _ in 0..QUEUE_LINES * 2 {
            sink.offer(SEVERITY_INFO, vec![b'x'; 1024]);
        }
        let started = Instant::now();
        assert!(!sink.close(Duration::from_millis(200)));
        assert!(started.elapsed() < Duration::from_secs(5));
        // The reader goes away: the thread's writes fail and it ends.
        drop(reader);
    }

    /// A reader that closed its end: writes fail, every line is counted,
    /// and nothing waits.
    #[test]
    fn a_closed_reader_counts_every_line() {
        /// Not a pipe: a process that another test starts may hold its other
        /// end for an instant.
        struct Closed;
        impl io::Write for Closed {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut sink = Sink::to_writer("closed", Box::new(Closed)).unwrap();
        for index in 0..100 {
            sink.offer(SEVERITY_INFO, line(index));
        }
        assert!(sink.close(Duration::from_secs(10)));
        assert_eq!(sink.dropped(), 100);
    }

    fn socket_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "mqttiumd-syslog-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn receive(server: &UnixDatagram) -> String {
        let mut buffer = [0_u8; 4096];
        let length = server.recv(&mut buffer).unwrap();
        String::from_utf8(buffer[..length].to_vec()).unwrap()
    }

    /// One datagram per record, `<PRI>mqttiumd[PID]: LINE`, the priority
    /// from the facility and the record's severity.
    #[test]
    fn syslog_datagram_received() {
        let path = socket_path();
        let server = UnixDatagram::bind(&path).unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut sink = Sink::spawn(Target::Syslog {
            socket: path.clone(),
            facility: FACILITY_DAEMON,
        })
        .unwrap();
        sink.offer(severity("ready"), b"{\"kind\":\"ready\"}\n".to_vec());
        sink.offer(
            severity("core_fault"),
            b"{\"kind\":\"core_fault\"}\n".to_vec(),
        );
        let pid = std::process::id();
        assert_eq!(
            receive(&server),
            format!("<29>mqttiumd[{pid}]: {{\"kind\":\"ready\"}}")
        );
        assert_eq!(
            receive(&server),
            format!("<27>mqttiumd[{pid}]: {{\"kind\":\"core_fault\"}}")
        );
        assert!(sink.close(Duration::from_secs(10)));
        assert_eq!(sink.dropped(), 0);
        let _ = std::fs::remove_file(&path);
    }

    /// No daemon listening: the record is dropped and counted, nothing
    /// waits; a daemon that appears later gets the next record, and the
    /// count becomes owed.
    #[test]
    fn syslog_without_a_daemon_counts_and_reconnects() {
        let path = socket_path();
        let mut sink = Sink::spawn(Target::Syslog {
            socket: path.clone(),
            facility: FACILITY_LOCAL0 + 5,
        })
        .unwrap();
        sink.offer(SEVERITY_INFO, b"lost\n".to_vec());
        let deadline = Instant::now() + Duration::from_secs(10);
        while sink.dropped() == 0 {
            assert!(Instant::now() < deadline, "the failed send was not counted");
            std::thread::sleep(Duration::from_millis(10));
        }
        let server = UnixDatagram::bind(&path).unwrap();
        server
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        sink.offer(SEVERITY_INFO, b"kept\n".to_vec());
        // local5 (21) * 8 + info (6).
        let pid = std::process::id();
        assert_eq!(receive(&server), format!("<174>mqttiumd[{pid}]: kept"));
        assert_eq!(sink.take_owed(SECOND), 1);
        assert!(sink.close(Duration::from_secs(10)));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn severities_follow_the_kind() {
        assert_eq!(severity("core_fault"), SEVERITY_ERROR);
        assert_eq!(severity("ready"), SEVERITY_NOTICE);
        assert_eq!(severity("connection_refused"), SEVERITY_WARNING);
        assert_eq!(severity("events_dropped"), SEVERITY_WARNING);
        assert_eq!(severity("session_queue_dropped"), SEVERITY_WARNING);
        assert_eq!(severity("connection_opened"), SEVERITY_INFO);
    }
}

/// Loom harness of the drop counts (ADR 0072): the sink's thread counts
/// failed writes while the emitting thread drops a line, resumes and takes
/// what is owed. Bounds: two threads, three drops, one resume, two takes.
#[cfg(all(loom, test))]
mod loom_tests {
    use super::*;
    use crate::loom_model::model;

    /// The emitter's resume: the product's, or (mutant) a read then a
    /// separate clear of `pending`, which erases a drop counted between
    /// them.
    fn conservation(load_then_store: bool) {
        model(move || {
            let counts = crate::sync::Arc::new(Counts::default());
            let thread_counts = crate::sync::Arc::clone(&counts);
            // `drain`: two writes fail.
            let drain = loom::thread::spawn(move || {
                thread_counts.drop_one();
                thread_counts.drop_one();
            });
            // `offer`: a line finds the queue full, the next is accepted;
            // the journal then takes what is owed.
            counts.drop_one();
            if load_then_store {
                let resumed = counts.pending.load(Ordering::Relaxed);
                counts.pending.store(0, Ordering::Relaxed);
                counts.owed.fetch_add(resumed, Ordering::Relaxed);
            } else {
                counts.resume();
            }
            let mut taken = counts.take_owed(0);
            drain.join().unwrap();
            counts.resume();
            taken += counts.take_owed(u64::MAX);
            let pending = counts.pending.load(Ordering::Relaxed);
            let owed = counts.owed.load(Ordering::Relaxed);
            let total = counts.total.load(Ordering::Relaxed);
            assert_eq!(total, 3);
            assert_eq!(
                pending + owed + taken,
                total,
                "drop count broken: pending {pending}, owed {owed}, taken {taken}"
            );
            assert_eq!(pending + owed, 0, "a drop was never announced");
        });
    }

    #[test]
    fn loom_sink_counts_drop_resume_conservation() {
        conservation(false);
    }

    #[test]
    #[should_panic(expected = "drop count broken")]
    fn loom_sink_counts_load_then_store_resume_mutant_fails() {
        conservation(true);
    }
}
