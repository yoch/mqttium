//! A journal whose file refuses its lines, at each level. The faults are
//! injected in the calls on the file (`faults`).
use super::faults::{Call, FULL_DISK};
use super::*;
use crate::events::{Clock, Level, MAX_TALLIES, OPS_KINDS};
use nix::errno::Errno;
use serde_json::{Map, Value, json};
use std::io::{Read as _, Write as _};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;

/// Far more than any step takes on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(60);
/// The bytes of a segment.
const SEGMENT: usize = 256 * 1024;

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
    /// With the journal's thread when the run goes on without its file.
    fn open(level: Level) -> Self {
        Self::build(level, |events| events.attended().unwrap())
    }

    /// Without the journal's thread: the test makes the tries itself.
    fn open_unattended() -> Self {
        Self::build(Level::Ops, |events| events)
    }

    fn build(level: Level, finish: impl FnOnce(Events) -> Events) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-suspension-test-{}-{}",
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

    fn path(&self) -> PathBuf {
        self.directory.join("events.jsonl")
    }

    fn file(&self) -> &JournalFile {
        self.events.out.file.as_ref().unwrap()
    }

    fn emit(&self, kind: &str) -> io::Result<()> {
        self.events.emit(kind, json!({}))
    }

    /// Fills the segment with a blank line: the next record changes it.
    fn fill_the_segment(&self) {
        let mut log = self.file().lock().unwrap();
        let mut blank = vec![b' '; SEGMENT - log.bytes - 1];
        blank.push(b'\n');
        log.open().unwrap().write_all(&blank).unwrap();
        log.bytes = SEGMENT;
    }

    fn suspended(&self) -> bool {
        self.file().lock().unwrap().suspension_mut().is_some()
    }

    /// The calls made on the file since the last look, and by whom.
    fn calls(&self) -> Vec<(Call, String)> {
        let log = self.file().lock().unwrap();
        std::mem::take(&mut log.faults.lock().unwrap().calls)
    }

    /// Runs `meanwhile` once, in the next `call` on the file.
    fn during(&self, call: Call, meanwhile: impl FnOnce() + Send + 'static) {
        let log = self.file().lock().unwrap();
        log.faults.lock().unwrap().meanwhile = Some((call, Box::new(meanwhile)));
    }

    /// One try, made here.
    fn try_here(&self) {
        try_file(self.file(), &Arc::downgrade(&self.events.out));
    }

    fn stop(&self) -> io::Result<()> {
        self.events.announce_owed_drops();
        self.events.emit_stopped(&Map::new())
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
        .filter(|line| !line.trim().is_empty())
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
/// first record after it, or after the marker of a new segment, for exactly
/// its size, and no number is written twice.
fn lacks(rows: &[Value]) -> u64 {
    let (mut expected, mut lacks) = (1, 0);
    for (index, row) in rows.iter().enumerate() {
        let seq = number(&row["seq"]);
        assert!(seq >= expected, "a number written twice: {row}");
        if seq > expected {
            let at = index + usize::from(row["kind"] == "log_rotated");
            let details = &rows[at]["details"];
            assert_eq!(details["state"], "resumed", "an unannounced hole: {row}");
            assert_eq!(number(&details["dropped"]), seq - expected, "{details}");
            assert_eq!(number(&details["since_seq"]), expected);
            let counts = rows[at + 1..]
                .iter()
                .take_while(|row| row["kind"] == "counters")
                .flat_map(|row| row["details"]["counts"].as_object().unwrap());
            let lost = counts.map(|(kind, count)| {
                assert!(kind.ends_with(LOST), "{kind}");
                number(count)
            });
            assert_eq!(lost.sum::<u64>(), seq - expected);
            lacks += seq - expected;
        }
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

/// Each refusal of a write, cut in the middle of its line or not. At `ops`
/// no record fails, the other destinations receive every one and are warned
/// once, and the file, once it takes lines again, says which numbers it
/// lacks and is written on. The thread that emits meets the refusal once:
/// every later call on the file is the journal's thread's.
#[test]
fn at_ops_a_refused_write_suspends_the_file_and_the_records_go_on() {
    let own = std::thread::current().name().unwrap().to_owned();
    for errno in [Errno::ENOSPC, Errno::EDQUOT, Errno::EIO] {
        for taken in [0, 40, usize::MAX] {
            let bench = Bench::open(Level::Ops);
            bench.emit("starting").unwrap();
            bench.events.refuse_file_for_test(&FULL_DISK, errno, taken);
            bench.calls();
            for _ in 0..50 {
                bench.emit("connection_opened").unwrap();
            }
            bench.emit("connection_closed").unwrap();
            assert!(bench.suspended());
            assert!(!bench.events.lost_records());
            try_now(bench.file());
            assert!(bench.suspended(), "the disk is still full");
            let calls = bench.calls();
            let mine = calls.iter().filter(|(_, thread)| *thread == own);
            assert_eq!(mine.count(), 1, "{calls:?}");
            bench.events.accept_file_for_test();
            try_now(bench.file());
            assert!(!bench.suspended());
            bench.emit("connection_opened").unwrap();
            bench.stop().unwrap();

            let ended = bench.end();
            // The warning is a record the file lacks too.
            assert_eq!(lacks(&ended.file), 52);
            assert_eq!(
                kinds(&ended.file),
                [
                    "starting",
                    "events_dropped",
                    "counters",
                    "connection_opened",
                    "stopped"
                ]
            );
            assert_eq!(
                ended.file[2]["details"]["counts"],
                json!({
                    "connection_closed_lost": "1",
                    "connection_opened_lost": "50",
                    "events_dropped_lost": "1",
                })
            );
            assert_eq!(ended.file[4]["details"]["events_lost"], "52");
            assert_complete(&ended.received);
            let (warned, resumed) = (
                announced(&ended.received, "suspended"),
                announced(&ended.received, "resumed"),
            );
            assert_eq!((warned.len(), resumed.len()), (1, 1));
            assert_eq!(warned[0]["seq"], "3", "at once");
            for announced in [warned[0], resumed[0]] {
                assert_eq!(announced["details"]["cause"], format!("{errno:?}"));
                assert_eq!(announced["details"]["step"], "append");
                assert_eq!(announced["details"]["sink"], "file");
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
            assert!(bench.events._attendant.is_none());
            bench.emit("starting").unwrap();
            bench.events.refuse_file_for_test(&FULL_DISK, errno, taken);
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
/// meet.
const ROTATIONS: [(Call, Errno); 6] = [
    (Call::Rename, Errno::EACCES),
    (Call::Rename, Errno::ENOSPC),
    (Call::Create, Errno::EMFILE),
    (Call::Create, Errno::ENOSPC),
    (Call::Append, Errno::ENOSPC),
    (Call::Sync, Errno::EIO),
];

/// A change of segment that fails at each of its steps: at `ops` the
/// journal's thread finishes it, and the new segment begins with its marker
/// and the numbers it lacks.
#[test]
fn at_ops_a_change_of_segment_that_fails_is_finished_later() {
    for (step, errno) in ROTATIONS {
        let bench = Bench::open(Level::Ops);
        bench.emit("starting").unwrap();
        bench.emit("ready").unwrap();
        bench.fill_the_segment();
        bench.events.refuse_file_for_test(&[step], errno, 30);
        bench.emit("connection_opened").unwrap();
        assert!(bench.suspended(), "{step:?}");
        bench.emit("connection_closed").unwrap();
        // A try that goes one step further, and no more.
        let next = if step == Call::Rename {
            Call::Create
        } else {
            Call::Reserve
        };
        bench.events.refuse_file_for_test(&[next], errno, 0);
        try_now(bench.file());
        assert!(bench.suspended(), "{step:?}");
        bench.events.accept_file_for_test();
        try_now(bench.file());
        assert!(!bench.suspended(), "{step:?}");
        bench.emit("connection_opened").unwrap();
        bench.stop().unwrap();

        let ended = bench.end();
        assert_eq!(kinds(&ended.previous), ["starting", "ready"], "{step:?}");
        assert_eq!(
            kinds(&ended.file),
            [
                "log_rotated",
                "events_dropped",
                "counters",
                "connection_opened",
                "stopped"
            ],
            "{step:?}"
        );
        assert_eq!(
            ended.file[0]["details"],
            json!({"discarded_through": "0", "previous_last_seq": "2", "retained_from": "1"})
        );
        assert_eq!(ended.file[1]["details"]["step"], "rotation");
        assert_eq!(ended.file[1]["details"]["cause"], format!("{errno:?}"));
        let all: Vec<Value> = [ended.previous, ended.file].concat();
        // The marker that was not written, the two records, the warning.
        assert_eq!(lacks(&all), 4, "{step:?}");
        // The marker that was not written reached no destination either.
        let received: Vec<u64> = ended
            .received
            .iter()
            .map(|row| number(&row["seq"]))
            .collect();
        assert_eq!(received, [1, 2, 4, 5, 6, 7, 8, 9, 10, 11], "{step:?}");
        assert_eq!(announced(&ended.received, "suspended").len(), 1);
    }
}

#[test]
fn at_audit_a_change_of_segment_that_fails_ends_the_run() {
    for (step, errno) in ROTATIONS {
        let bench = Bench::open(Level::Audit);
        bench.emit("starting").unwrap();
        bench.fill_the_segment();
        bench.events.refuse_file_for_test(&[step], errno, 0);
        assert!(bench.emit("ready").is_err(), "{step:?}");
        bench.events.accept_file_for_test();
        assert!(bench.emit("connection_opened").is_err());
        assert!(bench.stop().is_err());
        let ended = bench.end();
        // The record whose change of segment failed reaches nobody.
        assert_eq!(kinds(&ended.received), ["starting", "connection_opened"]);
    }
}

/// The file removed by someone else while it is open: its writes go on
/// unseen, and the change of segment finds nothing to rename.
#[test]
fn a_removed_file_is_opened_again_at_ops_and_ends_the_run_at_audit() {
    let bench = Bench::open(Level::Audit);
    std::fs::remove_file(bench.path()).unwrap();
    bench.emit("starting").unwrap();
    bench.fill_the_segment();
    assert!(bench.emit("ready").is_err());
    bench.end();

    let bench = Bench::open(Level::Ops);
    bench.emit("starting").unwrap();
    std::fs::remove_file(bench.path()).unwrap();
    bench.fill_the_segment();
    bench.emit("ready").unwrap();
    try_now(bench.file());
    bench.stop().unwrap();
    let ended = bench.end();
    assert!(ended.previous.is_empty());
    assert_eq!(
        kinds(&ended.file),
        ["log_rotated", "events_dropped", "counters", "stopped"]
    );
    assert_eq!(ended.file[1]["details"]["cause"], "ENOENT");
    // Nothing of the previous segment is kept.
    assert_eq!(
        ended.file[0]["details"],
        json!({"discarded_through": "1", "previous_last_seq": "1", "retained_from": "5"})
    );
    assert_eq!(number(&ended.file[0]["seq"]), 5);
}

/// A file removed, replaced or emptied while it is suspended, as an operator
/// who makes room does: the next segment is opened at its path. Going on
/// with the removed file would write where nobody reads, and hold its room.
#[test]
fn a_file_changed_by_someone_else_while_suspended_is_opened_again() {
    let removed: fn(&Path) = |path| std::fs::remove_file(path).unwrap();
    let replaced: fn(&Path) = |path| {
        std::fs::remove_file(path).unwrap();
        std::fs::write(path, "another\n").unwrap();
    };
    let emptied: fn(&Path) = |path| {
        drop(File::create(path).unwrap());
    };
    for change in [removed, replaced, emptied] {
        let bench = Bench::open(Level::Ops);
        bench.emit("starting").unwrap();
        bench
            .events
            .refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 7);
        bench.emit("ready").unwrap();
        change(&bench.path());
        bench.events.accept_file_for_test();
        try_now(bench.file());
        assert!(!bench.suspended());
        bench.stop().unwrap();
        let text = std::fs::read_to_string(bench.path()).unwrap();
        assert!(!text.contains('\0'), "a hole in the file: {text:?}");
        let file = rows(&text);
        assert_eq!(
            kinds(&file),
            ["log_rotated", "events_dropped", "counters", "stopped"]
        );
        assert_eq!(file[0]["details"]["retained_from"], "4");
    }
}

/// The records made while a try works on the file: none waits for it, and
/// the announcement counts them all.
#[test]
fn a_try_holds_up_no_record_and_counts_those_made_meanwhile() {
    for call in [Call::Cut, Call::Reserve] {
        let bench = Bench::open_unattended();
        bench.emit("starting").unwrap();
        bench
            .events
            .refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 7);
        bench.emit("ready").unwrap();
        bench.events.accept_file_for_test();
        // On the thread of the try itself: a lock it held would never be
        // given.
        let events = bench.events.clone();
        bench.during(call, move || {
            for _ in 0..100 {
                events.emit("connection_opened", json!({})).unwrap();
            }
        });
        bench.try_here();
        assert!(!bench.suspended());
        bench.stop().unwrap();
        let ended = bench.end();
        assert_eq!(lacks(&ended.file), 102);
        assert_complete(&ended.received);
    }
}

/// A medium that neither takes nor refuses holds the journal's thread alone,
/// and the end of the journal for a bounded time.
#[test]
fn a_try_that_hangs_holds_up_neither_the_records_nor_the_end() {
    let bench = Bench::open(Level::Ops);
    bench.events.refuse_file_for_test(&FULL_DISK, Errno::EIO, 0);
    let (hanging, hangs) = channel::<()>();
    let (release, released) = channel::<()>();
    bench.during(Call::Reserve, move || {
        hanging.send(()).unwrap();
        let _ = released.recv();
    });
    bench.emit("starting").unwrap();
    hangs.recv_timeout(PATIENCE).unwrap();
    for _ in 0..1_000 {
        bench.emit("connection_opened").unwrap();
    }
    bench.stop().unwrap();
    let ended = bench.end();
    assert_complete(&ended.received);
    assert_eq!(ended.received.last().unwrap()["kind"], "stopped");
    assert_eq!(
        ended.received.last().unwrap()["details"]["events_lost"],
        "1002"
    );
    drop(release);
}

/// The file is tried once a second whatever the number of records, and a
/// suspension warns once however many tries fail. What it keeps in memory
/// is a count for each kind.
#[test]
fn a_suspended_file_is_tried_at_a_bounded_rate_and_costs_bounded_memory() {
    let bench = Bench::open(Level::Ops);
    bench
        .events
        .refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 0);
    let began = Instant::now();
    let mut emitted = 0;
    while began.elapsed() < Duration::from_millis(2_500) {
        bench.emit(OPS_KINDS[emitted % OPS_KINDS.len()]).unwrap();
        emitted += 1;
        std::thread::sleep(Duration::from_micros(200));
    }
    let tries = u64::try_from(
        bench
            .calls()
            .iter()
            .filter(|(call, _)| *call == Call::Reserve)
            .count(),
    )
    .unwrap();
    let elapsed = began.elapsed().as_secs();
    assert!((1..=elapsed).contains(&tries), "{tries} in {elapsed} s");
    {
        let mut log = bench.file().lock().unwrap();
        let suspension = log.suspension_mut().unwrap();
        assert_eq!(suspension.dropped, emitted as u64 + 1);
        assert!(suspension.kinds.len() <= OPS_KINDS.len());
        assert!(OPS_KINDS.len() <= MAX_TALLIES);
    }
    bench.events.accept_file_for_test();
    until("the writes resume by themselves", || !bench.suspended());
    bench.stop().unwrap();
    let ended = bench.end();
    assert_eq!(lacks(&ended.file), emitted as u64 + 1);
    let warned = announced(&ended.received, "suspended");
    assert_eq!(warned.len(), 1);
}

/// The lines that resume the writes are refused in turn, cut in the middle
/// of the second: the file stays suspended and whole, nothing is announced,
/// and the next try writes them once.
#[test]
fn a_file_that_refuses_the_lines_that_resume_it_stays_suspended() {
    let bench = Bench::open(Level::Ops);
    bench.emit("starting").unwrap();
    bench
        .events
        .refuse_file_for_test(&[Call::Append], Errno::ENOSPC, 420);
    bench.emit("ready").unwrap();
    let whole = std::fs::read_to_string(bench.path()).unwrap();
    for _ in 0..3 {
        try_now(bench.file());
        assert!(bench.suspended());
        bench.emit("connection_opened").unwrap();
        let text = std::fs::read_to_string(bench.path()).unwrap();
        assert!(whole.starts_with(&text) && text.ends_with('\n'), "{text}");
    }
    bench.events.accept_file_for_test();
    try_now(bench.file());
    bench.stop().unwrap();
    let ended = bench.end();
    assert_eq!(lacks(&ended.file), 5);
    assert_complete(&ended.received);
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
        bench
            .events
            .refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 7);
        let lost = if refused_at_the_stop {
            // The refused `stopped` and the warning.
            2
        } else {
            bench.emit("ready").unwrap();
            bench.emit("connection_opened").unwrap();
            3
        };
        bench.stop().unwrap();
        bench.events.accept_file_for_test();
        bench.try_here();
        let ended = bench.end();
        assert_eq!(kinds(&ended.file), ["starting"]);
        let last = ended.received.last().unwrap();
        assert_eq!(last["kind"], "stopped");
        assert_eq!(last["details"], json!({"events_lost": lost.to_string()}));
        let stops = kinds(&ended.received);
        assert_eq!(stops.iter().filter(|kind| **kind == "stopped").count(), 1);
    }
}
