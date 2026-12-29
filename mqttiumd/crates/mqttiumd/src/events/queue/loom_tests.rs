//! Loom harnesses of the journal's queue (ADR 0072): the threads that emit,
//! the one that writes the file, and the end of the run. The file is a real
//! one; the journal's lock and its signal are Loom's.
//! Bounds: two threads that emit, up to three records, one of them refused
//! at most, and one change of file. A Loom condvar wait never times out:
//! a line nobody writes, a try nobody makes or an end nobody sees is a
//! deadlock, which Loom reports.
use super::super::segment::faults::FULL_DISK;
use super::super::{Clock, Events, Level};
use super::*;
use crate::loom_model::model;
use crate::settings::MAX_LOG;
use crate::wake::loom_tests::lost_signal;
use nix::errno::Errno;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// The files of a harness's journal, removed at its end.
struct Files {
    current: PathBuf,
    previous: PathBuf,
}

impl Files {
    fn new(name: &str) -> Self {
        let name = format!("mqttiumd-queue-{name}-{}", std::process::id());
        let current = std::env::temp_dir().join(name);
        let previous = current.with_extension("previous");
        Self { current, previous }
    }

    fn remove(&self) {
        let _ = std::fs::remove_file(&self.current);
        let _ = std::fs::remove_file(&self.previous);
    }

    /// The records of both files, in order.
    fn rows(&self) -> Vec<Value> {
        [records(&self.previous), records(&self.current)].concat()
    }
}

fn records(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let rows = text.lines().map(serde_json::from_str);
    rows.collect::<Result<_, _>>().unwrap()
}

impl Drop for Files {
    fn drop(&mut self) {
        self.remove();
    }
}

/// What a harness leaves out or does too late.
#[derive(Clone, Copy, PartialEq)]
enum Planted {
    Nothing,
    /// The queue's buffer is emptied once its lock was released.
    LateClear,
    /// The lines that the file lacks are counted before the write that ends
    /// its suspension.
    EarlyCount,
    /// The path is opened again after the lines that wait.
    LateReopen,
    /// A line, or a stop, that wakes nobody.
    Silent,
}

fn file(events: &Events) -> &Arc<JournalFile> {
    events.out.file.as_ref().unwrap()
}

/// The journal's thread.
fn run(mut writer: Writer, planted: Planted) {
    match planted {
        Planted::Nothing | Planted::Silent => writer.run(),
        Planted::LateClear => {
            while writer.take() {
                let mut log = writer.journal.lock().unwrap();
                log.queue().unwrap().waiting.clear();
                drop(log);
                writer.write();
            }
        }
        Planted::LateReopen => {
            while writer.take() {
                let reopen = std::mem::take(&mut writer.lines.reopen);
                assert!(writer.attempt().is_ok());
                writer.lines.reopen = reopen;
                writer.write();
            }
        }
        Planted::EarlyCount => {
            let journal = writer.journal.clone();
            let dropped = move |set: Option<u64>| {
                let mut log = journal.lock().unwrap();
                let suspension = log.queue().unwrap().suspension.as_mut();
                suspension.map_or(0, |it| {
                    it.dropped = set.unwrap_or(it.dropped);
                    it.dropped
                })
            };
            while writer.take() {
                let early = dropped(None);
                assert!(writer.attempt().is_ok());
                dropped(Some(early));
                writer.write();
            }
        }
    }
}

/// A journal in `files` and its thread.
fn journal(files: &Files, planted: Planted) -> (Events, loom::thread::JoinHandle<()>) {
    files.remove();
    let log = Events::open_file(&files.current, MAX_LOG).unwrap();
    let events = Events::from_outputs(Some(log), Vec::new(), Level::Ops, Clock::Off);
    let writer = Writer::new(file(&events), &events.out).unwrap();
    let writing = loom::thread::spawn(move || run(writer, planted));
    (events, writing)
}

/// The end of a journal, as the drop of its last clone: every number given
/// is in its files, once and in order, or among those that the record right
/// after them says the files lack.
fn assert_every_number_told(files: &Files, events: &Events, writing: loom::thread::JoinHandle<()>) {
    file(events).close();
    writing.join().unwrap();
    let number = |value: &Value| value.as_str().unwrap().parse::<u64>().unwrap();
    let mut expected = 1;
    for row in files.rows() {
        let details = &row["details"];
        let lacks = if details["state"] == "resumed" {
            number(&details["dropped"])
        } else {
            0
        };
        let seq = number(&row["seq"]);
        assert_eq!(seq, expected + lacks, "the file lacks a number untold");
        expected = seq + 1;
    }
    let given = file(events).lock().unwrap().seq;
    assert_eq!(expected, given + 1, "the file lacks a number untold");
}

/// Two threads emit a record each while the third takes the lines that wait.
fn two_records_race_the_exchange(name: &str, planted: Planted) {
    let files = Files::new(name);
    model(move || {
        let (events, writing) = journal(&files, planted);
        let other = events.clone();
        let emitter = loom::thread::spawn(move || other.emit("ready", json!({})).unwrap());
        events.emit("starting", json!({})).unwrap();
        emitter.join().unwrap();
        assert_every_number_told(&files, &events, writing);
    });
}

#[test]
fn loom_queue_two_records_race_the_exchange() {
    two_records_race_the_exchange("exchange", Planted::Nothing);
}

#[test]
#[should_panic(expected = "the file lacks a number untold")]
fn loom_queue_late_clear_mutant_fails() {
    two_records_race_the_exchange("late-clear", Planted::LateClear);
}

/// The second of three records finds the segment full, whichever lines are
/// written together: it is in the next one, after its marker.
#[test]
fn loom_queue_the_segment_changes_among_the_lines() {
    let files = Files::new("segment");
    model(move || {
        let (events, writing) = journal(&files, Planted::Nothing);
        events.emit("starting", json!({})).unwrap();
        file(&events).lock().unwrap().bytes = MAX_LOG;
        let other = events.clone();
        let emitter = loom::thread::spawn(move || other.emit("ready", json!({})).unwrap());
        events.emit("ready", json!({})).unwrap();
        emitter.join().unwrap();
        assert_every_number_told(&files, &events, writing);
        let kinds = |rows: Vec<Value>| -> Vec<String> {
            let kinds = rows
                .iter()
                .map(|row| row["kind"].as_str().unwrap().to_owned());
            kinds.collect()
        };
        assert_eq!(
            kinds(files.rows()),
            ["starting", "log_rotated", "ready", "ready"]
        );
        assert!(files.previous.exists());
    });
}

/// The file is moved and its path opened again while another thread emits:
/// the record after that is in the new file, and no number is missing.
fn a_moved_file_is_left(name: &str, planted: Planted) {
    let files = Files::new(name);
    model(move || {
        let (events, writing) = journal(&files, planted);
        let other = events.clone();
        let emitter = loom::thread::spawn(move || other.emit("starting", json!({})).unwrap());
        std::fs::rename(&files.current, &files.previous).unwrap();
        events.reopen_file().unwrap();
        events.emit("ready", json!({})).unwrap();
        emitter.join().unwrap();
        assert_every_number_told(&files, &events, writing);
        assert!(
            records(&files.current)
                .iter()
                .any(|row| row["kind"] == "ready"),
            "a record after the reopening is in the moved file"
        );
    });
}

#[test]
fn loom_queue_a_moved_file_is_left() {
    a_moved_file_is_left("moved", Planted::Nothing);
}

#[test]
#[should_panic(expected = "a record after the reopening is in the moved file")]
fn loom_queue_late_reopen_mutant_fails() {
    a_moved_file_is_left("late-reopen", Planted::LateReopen);
}

/// The queue has room for one record: those that find none are counted while
/// the thread writes the first, and the file says how many it lacks.
fn a_full_queue_and_its_return(name: &str, planted: Planted) {
    let files = Files::new(name);
    model(move || {
        let (events, writing) = journal(&files, planted);
        file(&events).lock().unwrap().queue_bytes = 1_200;
        // More than half the room, less than all of it.
        let long = || json!({"text": "x".repeat(700)});
        let other = events.clone();
        let emitter = loom::thread::spawn(move || other.emit("ready", long()).unwrap());
        events.emit("starting", long()).unwrap();
        events.emit("ready", long()).unwrap();
        emitter.join().unwrap();
        assert_every_number_told(&files, &events, writing);
    });
}

#[test]
fn loom_queue_a_full_queue_and_its_return() {
    a_full_queue_and_its_return("full", Planted::Nothing);
}

#[test]
#[should_panic(expected = "the file lacks a number untold")]
fn loom_queue_early_count_mutant_fails() {
    a_full_queue_and_its_return("early-count", Planted::EarlyCount);
}

/// A thread emits a record, as another does, and waits until the file has
/// it.
fn a_record_is_waited_for(name: &str, planted: Planted) {
    let files = Files::new(name);
    model(move || {
        let (events, writing) = journal(&files, planted);
        if planted == Planted::Silent {
            // The thread sleeps and nobody knows.
            file(&events).lock().unwrap().queue().unwrap().idle = false;
        }
        events.emit("starting", json!({})).unwrap();
        events.wait_for_the_file();
        assert_eq!(files.rows().len(), 1);
        assert_every_number_told(&files, &events, writing);
    });
}

#[test]
fn loom_queue_a_record_is_waited_for() {
    a_record_is_waited_for("waited", Planted::Nothing);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_queue_silent_line_mutant_fails() {
    lost_signal(
        "events::queue::loom_tests::loom_queue_silent_line_mutant_fails",
        || a_record_is_waited_for("silent-line", Planted::Silent),
    );
}

/// The run stops while the thread writes the last lines, or waits for the
/// next try of a file that refused them (`refused`): the file has them all,
/// and `stopped` last.
fn a_stop_waits_for_the_last_lines(name: &str, refused: bool, planted: Planted) {
    let files = Files::new(name);
    model(move || {
        let (events, writing) = journal(&files, planted);
        if refused {
            events.refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 7);
        }
        events.emit("starting", json!({})).unwrap();
        if refused {
            let mut log = file(&events).lock().unwrap();
            while log.queue().unwrap().refusals == 0 {
                log = file(&events).changed.wait(log).unwrap();
            }
            drop(log);
            events.accept_file_for_test();
        }
        if planted == Planted::Silent {
            let mut log = file(&events).lock().unwrap();
            log.queue().unwrap().now = true;
            assert!(file(&events).wait(log, CLOSE_WAIT).is_some());
        }
        events.announce_owed_drops();
        events.emit_stopped(serde_json::Map::new()).unwrap();
        assert_eq!(files.rows().last().unwrap()["kind"], "stopped");
        assert_every_number_told(&files, &events, writing);
    });
}

#[test]
fn loom_queue_a_stop_waits_for_the_last_lines() {
    a_stop_waits_for_the_last_lines("stop", false, Planted::Nothing);
}

#[test]
fn loom_queue_a_stop_asks_for_a_try() {
    a_stop_waits_for_the_last_lines("try", true, Planted::Nothing);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_queue_silent_stop_mutant_fails() {
    lost_signal(
        "events::queue::loom_tests::loom_queue_silent_stop_mutant_fails",
        || a_stop_waits_for_the_last_lines("silent-stop", true, Planted::Silent),
    );
}
