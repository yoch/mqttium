//! A journal whose file refuses its lines, or takes none, at each level.
//! The faults are injected in the calls on the file (`segment::faults`).
use super::super::segment::faults::{Call, FULL_DISK, Held};
use super::super::sink::Sink;
use super::super::{BARRIER, Clock, Events, Level, MAX_TALLIES, OPS_KINDS};
use super::*;
use nix::errno::Errno;
use serde_json::{Map, Value, json};
use std::io::Read as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;

/// Far more than any step takes on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(60);
/// The bytes of a segment.
const SEGMENT: usize = 256 * 1024;
const LEVELS: [Level; 3] = [Level::Audit, Level::Ops, Level::Detail];
/// The levels whose file has a queue.
const QUEUED: [Level; 2] = [Level::Ops, Level::Detail];
/// The name of the thread that writes the file.
const THREAD: &str = "mqttiumd-log-file";

/// A journal on a file and one other destination.
struct Bench {
    directory: PathBuf,
    events: Events,
    received: JoinHandle<String>,
}

/// What each destination holds once the journal is dropped.
struct Ended {
    previous: Vec<Value>,
    file: Vec<Value>,
    received: Vec<Value>,
}

impl Bench {
    /// With the journal's thread, unless every record is owed.
    fn open(level: Level) -> Self {
        Self::build(level, |events| events.writing().unwrap())
    }

    /// Without that thread: the test writes the lines that wait when it
    /// chooses.
    fn by_hand() -> (Self, Writer) {
        let bench = Self::build(Level::Ops, |events| events);
        let writer = Writer::new(bench.file(), &bench.events.out).unwrap();
        (bench, writer)
    }

    fn build(level: Level, finish: impl FnOnce(Events) -> Events) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-queue-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&directory).unwrap();
        let (mut reader, writer) = io::pipe().unwrap();
        let received = std::thread::spawn(move || {
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        let file = Events::open_file(&directory.join("events.jsonl"), SEGMENT).unwrap();
        let sink = Sink::to_writer("stdout", Box::new(writer)).unwrap();
        let events = Events::from_outputs(Some(file), vec![sink], level, Clock::System);
        Self {
            directory,
            events: finish(events),
            received,
        }
    }

    /// The queue has room for `bytes`.
    fn with_room(self, bytes: usize) -> Self {
        self.file().lock().unwrap().queue_bytes = bytes;
        self
    }

    fn path(&self) -> PathBuf {
        self.directory.join("events.jsonl")
    }

    fn file(&self) -> &Arc<JournalFile> {
        self.events.out.file.as_ref().unwrap()
    }

    fn emit(&self, kind: &str) -> io::Result<()> {
        self.events.emit(kind, json!({}))
    }

    /// The segment is full: the next record begins another.
    fn fill_the_segment(&self) {
        let mut log = self.file().lock().unwrap();
        log.bytes = log.max_bytes;
    }

    /// What the file lacks, while it is suspended.
    fn lacks_now(&self) -> Option<u64> {
        let mut log = self.file().lock().unwrap();
        let suspension = log.queue().unwrap().suspension.as_ref();
        suspension.map(|suspension| suspension.dropped)
    }

    /// The calls made on the file since the last look, and by whom.
    fn calls(&self) -> Vec<(Call, String)> {
        let log = self.file().lock().unwrap();
        std::mem::take(&mut log.faults.lock().unwrap().calls)
    }

    /// Holds the journal's thread in a write, which this returns in.
    fn hold(&self) -> Held {
        let held = self.events.hold_file_for_test();
        self.emit("starting").unwrap();
        held.wait_until_reached();
        held
    }

    fn refuse(&self, calls: &[Call], errno: Errno, taken: usize) {
        self.events.refuse_file_for_test(calls, errno, taken);
    }

    /// Waits until the file refused a line.
    fn wait_until_refused(&self) {
        until("a line is refused", || {
            self.file().lock().unwrap().queue().unwrap().refusals > 0
        });
    }

    /// Asks for the next try now, and waits for what it comes to.
    fn try_now(&self) -> Wait {
        let mut log = self.file().lock().unwrap();
        log.queue().unwrap().now = true;
        self.file().changed.notify_all();
        self.file().wait(log, PATIENCE).unwrap().1
    }

    fn stop(&self) -> io::Result<()> {
        self.events.announce_owed_drops();
        self.events.emit_stopped(Map::new())
    }

    fn end(self) -> Ended {
        drop(self.events);
        let ended = Ended {
            previous: lines(&self.directory.join("events.jsonl.previous")),
            file: lines(&self.directory.join("events.jsonl")),
            received: rows(&self.received.join().unwrap()),
        };
        let _ = std::fs::remove_dir_all(&self.directory);
        ended
    }
}

/// The records of the file at `path`, each on a whole line.
fn lines(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    assert!(
        text.is_empty() || text.ends_with('\n'),
        "a cut line: {text}"
    );
    rows(&text)
}

fn rows(text: &str) -> Vec<Value> {
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|error| panic!("{error}: {line}")))
        .collect()
}

fn number(value: &Value) -> u64 {
    let text = value.as_str().unwrap_or_else(|| panic!("{value}"));
    text.parse().unwrap()
}

fn kinds(rows: &[Value]) -> Vec<&str> {
    rows.iter()
        .map(|row| row["kind"].as_str().unwrap())
        .collect()
}

fn announced<'a>(rows: &'a [Value], state: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row["kind"] == "events_dropped" && row["details"]["state"] == state)
        .collect()
}

/// How many numbers the file's records lack: each hole is announced by the
/// record right after it, for exactly its size and by kind, no announcement
/// comes without its hole, and no number is written twice.
fn lacks(rows: &[Value]) -> u64 {
    let (mut expected, mut lacks) = (1, 0);
    for (index, row) in rows.iter().enumerate() {
        let seq = number(&row["seq"]);
        assert!(seq >= expected, "a number written twice: {row}");
        let hole = seq - expected;
        let details = &row["details"];
        if details["state"] == "resumed" {
            assert_eq!(number(&details["dropped"]), hole, "{row}");
            assert_eq!(number(&details["since_seq"]), expected, "{row}");
            let counts = rows[index + 1..]
                .iter()
                .take_while(|row| row["kind"] == "counters")
                .flat_map(|row| row["details"]["counts"].as_object().unwrap());
            let lost = counts.map(|(kind, count)| {
                assert!(kind.ends_with(LOST), "{kind}");
                number(count)
            });
            assert_eq!(lost.sum::<u64>(), hole);
        } else {
            assert_eq!(hole, 0, "an unannounced hole: {row}");
        }
        lacks += hole;
        expected = seq + 1;
    }
    lacks
}

/// Every number, once each and in order.
fn assert_complete(rows: &[Value]) {
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(number(&row["seq"]), index as u64 + 1, "{row}");
    }
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A file that neither takes its lines nor refuses them holds no thread
/// that emits, and the other destinations receive every record meanwhile.
/// It has every line once it takes them, and only its own thread called it.
#[test]
fn a_write_that_hangs_holds_no_record() {
    for level in QUEUED {
        let bench = Bench::open(level);
        let held = bench.hold();
        for _ in 0..1_000 {
            bench.emit("connection_opened").unwrap();
        }
        assert_eq!(bench.lacks_now(), None);
        drop(held);
        bench.stop().unwrap();
        let calls = bench.calls();
        assert!(calls.iter().all(|(_, by)| by == THREAD), "{calls:?}");
        let ended = bench.end();
        assert_eq!(ended.file.len(), 1_002);
        assert_eq!(ended.file, ended.received);
        assert_complete(&ended.file);
    }
}

/// The queue is full: the file lacks the lines from there on, and none
/// enters before the one that says how many are missing, even one shorter
/// than those that found no room. The other destinations receive them all,
/// and are warned at the first.
#[test]
fn a_full_queue_counts_the_lines_that_the_file_lacks() {
    let bench = Bench::open(Level::Ops).with_room(4_096);
    let held = bench.hold();
    let mut entered = 1;
    while bench.lacks_now().is_none() {
        bench.emit("connection_opened").unwrap();
        entered += 1;
        assert!(entered < 100, "the queue has no bound");
    }
    entered -= 1;
    assert_eq!(bench.lacks_now(), Some(2), "the line, and the warning");
    for _ in 0..10 {
        bench.emit("connection_closed").unwrap();
    }
    bench.emit("ready").unwrap();
    assert_eq!(bench.lacks_now(), Some(13));
    drop(held);
    until("the file is written again", || bench.lacks_now().is_none());
    bench.emit("connection_opened").unwrap();
    bench.stop().unwrap();

    let ended = bench.end();
    assert_eq!(lacks(&ended.file), 13);
    assert_eq!(
        kinds(&ended.file[entered..]),
        ["events_dropped", "counters", "connection_opened", "stopped"]
    );
    assert_eq!(
        ended.file[entered + 1]["details"]["counts"],
        json!({
            "connection_closed_lost": "10",
            "connection_opened_lost": "1",
            "events_dropped_lost": "1",
            "ready_lost": "1",
        })
    );
    assert_eq!(ended.file.last().unwrap()["details"]["events_lost"], "13");
    assert_complete(&ended.received);
    let (warned, resumed) = (
        announced(&ended.received, "suspended"),
        announced(&ended.received, "resumed"),
    );
    assert_eq!((warned.len(), resumed.len()), (1, 1));
    assert_eq!(number(&warned[0]["seq"]), entered as u64 + 2, "at once");
    assert_eq!(warned[0]["details"]["dropped"], "1");
    for announced in [warned[0], resumed[0]] {
        assert_eq!(announced["details"]["cause"], "queue_full");
        assert_eq!(announced["details"]["step"], "append");
        assert_eq!(announced["details"]["sink"], "file");
    }
}

/// Each refusal of a write, cut in the middle of its line or not. No record
/// fails, the lines wait, the other destinations are warned once, and the
/// file has every line once it takes them. The thread that emits makes no
/// call on the file.
#[test]
fn a_refused_write_is_made_again_and_loses_nothing() {
    for level in QUEUED {
        for errno in [Errno::ENOSPC, Errno::EDQUOT, Errno::EIO] {
            for taken in [0, 40, 420, usize::MAX] {
                let bench = Bench::open(level);
                bench.emit("starting").unwrap();
                bench.refuse(&FULL_DISK, errno, taken);
                for _ in 0..50 {
                    bench.emit("connection_opened").unwrap();
                }
                bench.wait_until_refused();
                bench.emit("connection_closed").unwrap();
                assert_eq!(bench.try_now(), Wait::Refused, "the disk is still full");
                assert_eq!(bench.lacks_now(), Some(0));
                assert!(!bench.events.lost_records());
                bench.events.accept_file_for_test();
                assert_eq!(bench.try_now(), Wait::Written);
                assert_eq!(bench.lacks_now(), None);
                bench.stop().unwrap();

                let calls = bench.calls();
                assert!(calls.iter().all(|(_, by)| by == THREAD), "{calls:?}");
                let ended = bench.end();
                assert_eq!(lacks(&ended.file), 0);
                assert_eq!(ended.file, ended.received);
                assert_complete(&ended.file);
                assert_eq!(ended.file.last().unwrap()["details"], json!({}));
                let (warned, resumed) = (
                    announced(&ended.file, "suspended"),
                    announced(&ended.file, "resumed"),
                );
                assert_eq!((warned.len(), resumed.len()), (1, 1));
                for announced in [warned[0], resumed[0]] {
                    assert_eq!(announced["details"]["dropped"], "0");
                    assert_eq!(announced["details"]["cause"], format!("{errno:?}"));
                    assert_eq!(announced["details"]["step"], "append");
                }
            }
        }
    }
}

/// The same refusals at `audit`: the record fails, no later one is written,
/// nothing tries the file again and the run cannot stop cleanly.
#[test]
fn at_audit_a_refused_write_fails_its_record_and_the_run() {
    for errno in [Errno::ENOSPC, Errno::EDQUOT, Errno::EIO] {
        for taken in [0, usize::MAX] {
            let bench = Bench::open(Level::Audit);
            assert!(bench.events._writing.is_none());
            bench.emit("starting").unwrap();
            bench.refuse(&FULL_DISK, errno, taken);
            bench.calls();
            assert!(bench.emit("frame_queued").is_err());
            assert!(bench.events.lost_records());
            bench.events.accept_file_for_test();
            assert!(bench.emit("connection_opened").is_err());
            assert!(bench.stop().is_err());
            assert_eq!(bench.calls().len(), 1);
            let ended = bench.end();
            let written = if taken == 0 { 1 } else { 2 };
            assert_eq!(ended.file.len(), written);
            // The others received the records, and no clean stop.
            assert_eq!(
                kinds(&ended.received),
                ["starting", "frame_queued", "connection_opened"]
            );
        }
    }
}

/// The steps of a change of segment that can fail, with an error each can
/// meet, and the step that the announcements name.
const ROTATIONS: [(Call, Errno, &str); 6] = [
    (Call::Rename, Errno::EACCES, ROTATION),
    (Call::Rename, Errno::ENOSPC, ROTATION),
    (Call::Create, Errno::EMFILE, ROTATION),
    (Call::Create, Errno::ENOSPC, ROTATION),
    (Call::Append, Errno::ENOSPC, APPEND),
    (Call::Sync, Errno::EIO, APPEND),
];

/// A change of segment that fails at each of its steps is finished later:
/// the new segment begins with its marker, and nothing is lost.
#[test]
fn a_change_of_segment_that_fails_is_finished_later() {
    for (step, errno, named) in ROTATIONS {
        let bench = Bench::open(Level::Ops);
        bench.emit("starting").unwrap();
        bench.emit("ready").unwrap();
        // The file has both: what is refused is the change of segment.
        bench.file().written_for_test();
        bench.fill_the_segment();
        bench.refuse(&[step], errno, 30);
        bench.emit("connection_opened").unwrap();
        bench.wait_until_refused();
        bench.emit("connection_closed").unwrap();
        // A try that goes one step further, and no more.
        let next = match step {
            Call::Rename => Call::Create,
            Call::Create => Call::Append,
            _ => Call::Reserve,
        };
        bench.refuse(&[next], errno, 0);
        assert_eq!(bench.try_now(), Wait::Refused, "{step:?}");
        bench.events.accept_file_for_test();
        assert_eq!(bench.try_now(), Wait::Written, "{step:?}");
        bench.stop().unwrap();

        let ended = bench.end();
        assert_eq!(kinds(&ended.previous), ["starting", "ready"], "{step:?}");
        assert_eq!(
            kinds(&ended.file)[..2],
            ["log_rotated", "connection_opened"]
        );
        assert_eq!(
            ended.file[0]["details"],
            json!({"discarded_through": "0", "previous_last_seq": "2", "retained_from": "1"})
        );
        let all: Vec<Value> = [ended.previous, ended.file].concat();
        assert_eq!(lacks(&all), 0, "{step:?}");
        assert_eq!(all, ended.received);
        assert_complete(&all);
        for state in ["suspended", "resumed"] {
            let announced = announced(&all, state);
            assert_eq!(announced.len(), 1, "{step:?}");
            assert_eq!(announced[0]["details"]["step"], named, "{step:?}");
            assert_eq!(announced[0]["details"]["cause"], format!("{errno:?}"));
        }
    }
}

#[test]
fn at_audit_a_change_of_segment_that_fails_ends_the_run() {
    for (step, errno, _) in ROTATIONS {
        let bench = Bench::open(Level::Audit);
        bench.emit("starting").unwrap();
        bench.fill_the_segment();
        bench.refuse(&[step], errno, 0);
        assert!(bench.emit("ready").is_err(), "{step:?}");
        bench.events.accept_file_for_test();
        assert!(bench.emit("connection_opened").is_err());
        assert!(bench.stop().is_err());
        let ended = bench.end();
        // The record whose change of segment failed reaches nobody.
        assert_eq!(kinds(&ended.received), ["starting", "connection_opened"]);
    }
}

/// The segment changes among the lines written together: those before are
/// the last of the previous one. It changes once at most among them, and the
/// next time once they are written.
#[test]
fn the_segment_changes_among_the_lines_written_together() {
    let (bench, mut writer) = Bench::by_hand();
    for _ in 0..3 {
        bench.emit("connection_opened").unwrap();
    }
    bench.fill_the_segment();
    bench.emit("connection_closed").unwrap();
    bench.fill_the_segment();
    bench.emit("connection_closed").unwrap();
    assert!(writer.take() && writer.write());
    let written = |name: &str| lines(&bench.directory.join(name));
    assert_eq!(
        kinds(&written("events.jsonl.previous")),
        ["connection_opened"; 3]
    );
    assert_eq!(
        kinds(&written("events.jsonl")),
        ["log_rotated", "connection_closed", "connection_closed"]
    );
    bench.emit("ready").unwrap();
    assert!(writer.take() && writer.write());
    let file = written("events.jsonl");
    assert_eq!(kinds(&file), ["log_rotated", "ready"]);
    assert_eq!(
        file[0]["details"],
        json!({"discarded_through": "3", "previous_last_seq": "6", "retained_from": "4"})
    );
    let ended = bench.end();
    assert_eq!(
        kinds(&ended.previous),
        ["log_rotated", "connection_closed", "connection_closed"]
    );
    assert_complete(&ended.received);
}

/// The file moved away while it is open, and nobody says so: its writes go
/// on there, and the change of segment, which finds nothing to rename, opens
/// the next one at the path.
#[test]
fn a_file_moved_away_is_left_at_the_change_of_segment() {
    for level in LEVELS {
        let bench = Bench::open(level);
        bench.emit("starting").unwrap();
        bench.file().written_for_test();
        let moved = bench.directory.join("events.jsonl.1");
        std::fs::rename(bench.path(), &moved).unwrap();
        bench.fill_the_segment();
        bench.emit("ready").unwrap();
        bench.stop().unwrap();
        let before = lines(&moved);
        let ended = bench.end();
        assert!(ended.previous.is_empty());
        assert_eq!(kinds(&ended.file), ["log_rotated", "ready", "stopped"]);
        assert_eq!([before, ended.file].concat(), ended.received);
        assert_complete(&ended.received);
    }
}

/// A file removed, replaced or emptied while it refuses its lines, as an
/// operator who makes room does: another is opened at its path, and has the
/// lines that waited. Going on with the removed file would write where
/// nobody reads, and hold its room. The marker of the next segment says
/// where this one began.
#[test]
fn a_file_changed_by_someone_else_while_it_refuses_is_opened_again() {
    let removed: fn(&Path) = |path| std::fs::remove_file(path).unwrap();
    let replaced: fn(&Path) = |path| {
        std::fs::remove_file(path).unwrap();
        std::fs::write(path, "another\n").unwrap();
    };
    let emptied: fn(&Path) = |path| {
        drop(std::fs::File::create(path).unwrap());
    };
    for change in [removed, replaced, emptied] {
        let bench = Bench::open(Level::Ops);
        bench.emit("starting").unwrap();
        // What follows is refused, and this is not.
        bench.file().written_for_test();
        bench.refuse(&FULL_DISK, Errno::ENOSPC, 7);
        bench.emit("ready").unwrap();
        bench.wait_until_refused();
        change(&bench.path());
        bench.events.accept_file_for_test();
        assert_eq!(bench.try_now(), Wait::Written);
        let text = std::fs::read_to_string(bench.path()).unwrap();
        assert!(!text.contains('\0'), "a hole in the file: {text:?}");
        assert_eq!(
            kinds(&rows(&text)),
            ["ready", "events_dropped", "events_dropped"]
        );
        bench.fill_the_segment();
        bench.stop().unwrap();
        let ended = bench.end();
        assert_eq!(ended.previous.len(), 3);
        assert_eq!(kinds(&ended.file), ["log_rotated", "stopped"]);
        assert_eq!(ended.file[0]["details"]["retained_from"], "2");
        assert_complete(&ended.received);
    }
}

/// A program that rotates logs moves the file or removes it, or puts an
/// empty one in its place, then asks for the path to be opened again. The
/// records before that are in the file it moved, on whole lines, the others
/// in the one at the path, and every number is in one of them, once. The
/// file moved is not touched any more, and does not become the previous
/// segment.
#[test]
fn a_file_moved_away_is_left_when_its_path_is_opened_again() {
    for level in LEVELS {
        for (kept, replaced) in [(true, false), (false, false), (true, true)] {
            let bench = Bench::open(level);
            bench.emit("starting").unwrap();
            bench.file().written_for_test();
            let moved = bench.directory.join("events.jsonl.1");
            if kept {
                std::fs::rename(bench.path(), &moved).unwrap();
            } else {
                std::fs::remove_file(bench.path()).unwrap();
            }
            if replaced {
                std::fs::write(bench.path(), "").unwrap();
                let mode = std::fs::Permissions::from_mode(0o640);
                std::fs::set_permissions(bench.path(), mode).unwrap();
            }
            bench.emit("connection_opened").unwrap();
            bench.file().written_for_test();
            bench.events.reopen_file().unwrap();
            until("a file at the path, without a record more", || {
                bench.path().exists()
            });
            bench.emit("ready").unwrap();
            bench.file().written_for_test();
            let mode = std::fs::metadata(bench.path()).unwrap().permissions();
            let expected = if replaced { 0o640 } else { 0o600 };
            assert_eq!(mode.mode() & 0o777, expected);
            // The marker of the next segment says where this one began.
            bench.fill_the_segment();
            bench.stop().unwrap();
            let before = lines(&moved);
            let ended = bench.end();
            if kept {
                assert_eq!(kinds(&before), ["starting", "connection_opened"]);
            }
            assert_eq!(kinds(&ended.previous), ["ready"]);
            assert_eq!(kinds(&ended.file), ["log_rotated", "stopped"]);
            assert_eq!(
                ended.file[0]["details"],
                json!({"discarded_through": "2", "previous_last_seq": "3", "retained_from": "3"})
            );
            assert_complete(&ended.received);
            assert_eq!(
                ended.received[2..],
                [ended.previous, ended.file].concat()[..]
            );
        }
    }
}

/// The path is opened again while a change of segment waits among the lines,
/// or is asked for at that moment: it is that change. The empty file put at
/// the path stays there, and the previous segment is left as it was.
#[test]
fn a_path_opened_again_is_the_change_of_segment_that_waits() {
    for asked_meanwhile in [false, true] {
        let (bench, mut writer) = Bench::by_hand();
        bench.emit("starting").unwrap();
        bench.fill_the_segment();
        bench.emit("connection_opened").unwrap();
        assert!(writer.take() && writer.write());
        let ready = || {
            bench.fill_the_segment();
            bench.emit("ready").unwrap();
        };
        if !asked_meanwhile {
            ready();
        }
        std::fs::rename(bench.path(), bench.directory.join("events.jsonl.1")).unwrap();
        std::fs::write(bench.path(), "").unwrap();
        let mode = std::fs::Permissions::from_mode(0o640);
        std::fs::set_permissions(bench.path(), mode).unwrap();
        bench.events.reopen_file().unwrap();
        assert!(writer.take());
        if asked_meanwhile {
            ready();
        }
        assert!(writer.write());
        bench.emit("connection_closed").unwrap();
        assert!(writer.take() && writer.write());

        let there = std::fs::metadata(bench.path()).unwrap();
        assert_eq!(there.permissions().mode() & 0o777, 0o640);
        let log = bench.file().lock().unwrap();
        assert_eq!((log.bytes as u64, log.first_seq), (there.len(), 4));
        drop(log);
        let ended = bench.end();
        assert_eq!(kinds(&ended.previous), ["starting"]);
        assert_eq!(
            kinds(&ended.file),
            ["log_rotated", "ready", "connection_closed"]
        );
        assert_complete(&ended.received);
    }
}

/// A file at the path that another run writes is not this one's to move.
#[test]
fn a_file_that_another_run_writes_is_left_where_it_is() {
    for level in LEVELS {
        let bench = Bench::open(level);
        bench.emit("starting").unwrap();
        bench.file().written_for_test();
        let moved = bench.directory.join("events.jsonl.1");
        std::fs::rename(bench.path(), &moved).unwrap();
        std::fs::write(bench.path(), "another\n").unwrap();
        let other = std::fs::File::open(bench.path()).unwrap();
        other.try_lock().unwrap();
        bench.events.reopen_file().unwrap();
        until("the failure is told", || lines(&moved).len() == 2);
        bench.stop().unwrap();
        assert_eq!(
            kinds(&lines(&moved)),
            ["starting", "log_reopen_failed", "stopped"]
        );
        assert_eq!(std::fs::read_to_string(bench.path()).unwrap(), "another\n");
        std::fs::remove_file(bench.path()).unwrap();
        assert!(bench.end().previous.is_empty());
    }
}

/// The path still leads to the file: nothing is opened, and nothing written.
#[test]
fn a_file_that_nobody_moved_stays_in_use() {
    for level in LEVELS {
        let bench = Bench::open(level);
        bench.emit("starting").unwrap();
        bench.file().written_for_test();
        bench.calls();
        bench.events.reopen_file().unwrap();
        bench.emit("ready").unwrap();
        bench.file().written_for_test();
        let calls: Vec<Call> = bench.calls().into_iter().map(|(call, _)| call).collect();
        assert_eq!(calls, [Call::Append]);
        assert_eq!(kinds(&lines(&bench.path())), ["starting", "ready"]);
        bench.end();
    }
}

/// A path that cannot be opened: the file moved away stays in use, no record
/// is lost or fails, and one says so.
#[test]
fn a_path_that_cannot_be_opened_again_leaves_the_file_in_use() {
    for level in LEVELS {
        let bench = Bench::open(level);
        bench.emit("starting").unwrap();
        bench.file().written_for_test();
        let moved = bench.directory.join("events.jsonl.1");
        std::fs::rename(bench.path(), &moved).unwrap();
        bench.refuse(&[Call::Create], Errno::EACCES, 0);
        bench.events.reopen_file().unwrap();
        until("the failure is told", || lines(&moved).len() == 2);
        bench.emit("ready").unwrap();
        bench.stop().unwrap();
        assert!(!bench.events.lost_records());
        let file = lines(&moved);
        let ended = bench.end();
        assert_eq!(
            kinds(&file),
            ["starting", "log_reopen_failed", "ready", "stopped"]
        );
        assert_eq!(
            file[1]["details"],
            json!({"cause": "EACCES", "sink": "file"})
        );
        assert_eq!(file, ended.received);
        assert!(ended.file.is_empty());
    }
}

/// A program that copies the file and empties it in place, without asking
/// for anything: the next record is the first of the file.
#[test]
fn a_file_emptied_in_place_has_the_next_record_first() {
    for level in LEVELS {
        let bench = Bench::open(level);
        bench.emit("starting").unwrap();
        bench.file().written_for_test();
        drop(std::fs::File::create(bench.path()).unwrap());
        bench.emit("ready").unwrap();
        bench.file().written_for_test();
        assert_eq!(kinds(&lines(&bench.path())), ["ready"]);
        bench.end();
    }
}

/// A barrier is acknowledged once its record is outside the broker: in the
/// file, and synced.
#[test]
fn a_barrier_waits_for_its_line() {
    let bench = Bench::open(Level::Ops);
    bench.emit("starting").unwrap();
    bench.calls();
    bench.emit("barrier_hit").unwrap();
    let calls = bench.calls();
    assert_eq!(calls.last().unwrap().0, Call::Sync, "{calls:?}");
    assert_eq!(kinds(&lines(&bench.path())), ["starting", "barrier_hit"]);
    bench.end();
}

/// The file is tried once a second whatever the number of records, and
/// warns once however many tries fail. What waits for it is bounded, in
/// bytes and then as a count for each kind.
#[test]
fn a_file_that_refuses_is_tried_at_a_bounded_rate_and_costs_bounded_memory() {
    const ROOM: usize = 16 * 1024;
    let bench = Bench::open(Level::Ops).with_room(ROOM);
    bench.refuse(&FULL_DISK, Errno::ENOSPC, 0);
    let began = Instant::now();
    // A barrier would wait for the file.
    let kinds: Vec<&str> = OPS_KINDS
        .iter()
        .copied()
        .filter(|kind| *kind != BARRIER)
        .collect();
    let mut emitted = 0;
    while began.elapsed() < Duration::from_millis(2_500) {
        bench.emit(kinds[emitted % kinds.len()]).unwrap();
        emitted += 1;
        std::thread::sleep(Duration::from_micros(200));
    }
    let calls = bench.calls();
    let tries = calls.iter().filter(|(call, _)| *call == Call::Reserve);
    let tries = u64::try_from(tries.count()).unwrap();
    let elapsed = began.elapsed().as_secs();
    assert!((1..=elapsed).contains(&tries), "{tries} in {elapsed} s");
    {
        let mut log = bench.file().lock().unwrap();
        let queue = log.queue().unwrap();
        assert!(queue.waiting.bytes.len() + queue.taken.0 <= ROOM);
        // Each number given is one line, and the warning is another.
        let lines = queue.lines();
        let suspension = queue.suspension.as_ref().unwrap();
        assert_eq!(suspension.dropped + lines, emitted as u64 + 1);
        assert!(suspension.kinds.len() <= OPS_KINDS.len());
        assert!(OPS_KINDS.len() <= MAX_TALLIES);
    }
    let lost = bench.lacks_now().unwrap();
    assert!(lost > 0, "{emitted} lines find room in {ROOM} bytes");
    bench.events.accept_file_for_test();
    until("the file is written again by itself", || {
        bench.lacks_now().is_none()
    });
    bench.stop().unwrap();
    let ended = bench.end();
    assert_eq!(lacks(&ended.file), lost);
    assert_complete(&ended.received);
    assert_eq!(announced(&ended.received, "suspended").len(), 1);
}

/// A file that takes a part of its lines at each try has each of them once,
/// whole at every moment, however it cuts them.
#[test]
fn a_file_that_takes_a_part_at_each_try_has_each_line_once() {
    let (bench, writer) = Bench::by_hand();
    for _ in 0..11 {
        bench.emit("connection_opened").unwrap();
    }
    bench.refuse(&[Call::Append], Errno::ENOSPC, 420);
    // Its first write is of all the lines.
    let writing = std::thread::spawn(move || writer.run());
    bench.wait_until_refused();
    let mut before = lines(&bench.path()).len();
    assert!(before > 0, "no line in 420 bytes");
    for _ in 0..3 {
        assert_eq!(bench.try_now(), Wait::Refused);
        let written = lines(&bench.path()).len();
        assert!(written > before, "no line in 420 bytes");
        before = written;
    }
    bench.events.accept_file_for_test();
    bench.stop().unwrap();
    bench.file().close();
    writing.join().unwrap();
    let ended = bench.end();
    assert_eq!(ended.file, ended.received);
    assert_complete(&ended.file);
    assert_eq!(announced(&ended.received, "suspended").len(), 1);
    assert_eq!(announced(&ended.received, "resumed").len(), 1);
}

/// The end of a run whose file refuses lines: whatever it refuses last, the
/// run ends well, the other destination receives `stopped` once and last,
/// with what the file lacks, and nothing is written after it.
#[test]
fn a_run_stopped_without_its_file_says_what_the_file_lacks() {
    for refused_at_the_stop in [false, true] {
        let bench = Bench::open(Level::Ops);
        bench.emit("starting").unwrap();
        // The file has this line, and refuses the next.
        bench.file().written_for_test();
        bench.refuse(&FULL_DISK, Errno::ENOSPC, 7);
        let lost = if refused_at_the_stop {
            // The refused `stopped` and the warning.
            2
        } else {
            bench.emit("ready").unwrap();
            bench.emit("connection_opened").unwrap();
            bench.wait_until_refused();
            3
        };
        bench.stop().unwrap();
        bench.events.accept_file_for_test();
        let ended = bench.end();
        assert_eq!(kinds(&ended.file), ["starting"]);
        let last = ended.received.last().unwrap();
        assert_eq!(last["details"], json!({"events_lost": lost.to_string()}));
        assert_eq!(last["kind"], "stopped");
        let stops = kinds(&ended.received);
        assert_eq!(stops.iter().filter(|kind| **kind == "stopped").count(), 1);
    }
}

/// The end of a run whose file neither takes nor refuses its lines waits for
/// it for a bounded time, and says what it lacks, and apart what it may
/// still have.
#[test]
fn a_run_stops_while_a_write_hangs() {
    let bench = Bench::open(Level::Ops);
    let held = bench.hold();
    bench.emit("ready").unwrap();
    bench.stop().unwrap();
    let ended = bench.end();
    assert!(ended.file.is_empty());
    assert_eq!(kinds(&ended.received), ["starting", "ready", "stopped"]);
    assert_eq!(
        ended.received[2]["details"],
        json!({"events_lost": "1", "events_unconfirmed": "1"})
    );
    drop(held);
}

/// The write that hangs is that of the run's last record: the file has it
/// once the write ends, under the number the other destination received.
#[test]
fn a_last_record_whose_write_hangs_has_one_number() {
    let bench = Bench::open(Level::Ops);
    bench.emit("starting").unwrap();
    bench.file().written_for_test();
    let held = bench.events.hold_file_for_test();
    bench.stop().unwrap();
    held.wait_until_reached();
    drop(held);
    until("the write ends", || lines(&bench.path()).len() == 2);
    let ended = bench.end();
    for rows in [&ended.file, &ended.received] {
        assert_eq!(kinds(rows), ["starting", "stopped"]);
        assert_complete(rows);
    }
    assert_eq!(ended.file[1]["details"], json!({}));
    assert_eq!(
        ended.received[1]["details"],
        json!({"events_unconfirmed": "1"})
    );
}

/// A run that returns without its last record, as after a refused start,
/// leaves the lines emitted before in the file.
#[test]
fn a_run_that_returns_early_has_its_lines_in_the_file() {
    let bench = Bench::open(Level::Ops);
    let end = bench.events.until_the_end();
    let held = bench.hold();
    bench.emit("startup_or_runtime_refused").unwrap();
    drop(held);
    drop(end);
    assert_eq!(
        kinds(&lines(&bench.path())),
        ["starting", "startup_or_runtime_refused"]
    );
    bench.end();
}
