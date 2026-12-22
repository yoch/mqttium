//! Loom harnesses of a suspended journal file (ADR 0072): a try of the
//! journal's thread races records of the run, and the stop asks for a try.
//! The file is a real one; the journal's lock and its signal are Loom's.
//! Bounds: one record refused before the race, two during it, one try; the
//! journal's thread, one try asked for and the end. A Loom condvar wait
//! never times out: a try asked for and never made, or an end never seen,
//! is a deadlock, which Loom reports.
use super::faults::FULL_DISK;
use super::*;
use crate::delivery_shard::loom_tests::model;
use crate::events::{Clock, Level, MAX_LOG};
use crate::wake::loom_tests::lost_signal;
use nix::errno::Errno;
use serde_json::{Value, json};

/// The path of a harness's journal, removed at its end.
struct JournalPath(PathBuf);

impl JournalPath {
    fn new(name: &str) -> Self {
        let name = format!("mqttiumd-suspension-{name}-{}", std::process::id());
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for JournalPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A journal at `path` whose file has just refused its first record, and
/// takes lines again.
fn suspended(path: &Path) -> Events {
    let _ = std::fs::remove_file(path);
    let file = Events::open_file(path, MAX_LOG).unwrap();
    let events = Events::from_outputs(Some(file), Vec::new(), Level::Ops, Clock::Off);
    events.refuse_file_for_test(&FULL_DISK, Errno::ENOSPC, 7);
    events.emit("starting", json!({})).unwrap();
    events.accept_file_for_test();
    events
}

fn file(events: &Events) -> &Arc<JournalFile> {
    events.out.file.as_ref().unwrap()
}

fn number(value: &Value) -> u64 {
    value.as_str().unwrap().parse().unwrap()
}

/// Every number up to the last is in the file, once, or among those the
/// first record after it says the file lacks.
fn assert_every_number_told(events: &Events, path: &Path) {
    let mut expected = 1;
    for line in std::fs::read_to_string(path).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let seq = number(&row["seq"]);
        let lacks = match &row["details"]["dropped"] {
            Value::Null => 0,
            dropped => number(dropped),
        };
        assert_eq!(seq, expected + lacks, "the file lacks a number untold");
        expected = seq + 1;
    }
    assert_eq!(expected, file(events).lock().unwrap().seq + 1);
}

/// `try_file`, or (mutant) one that announces what the file lacked when it
/// took the file.
fn a_try_races_two_records(name: &str, stale: bool) {
    let path = JournalPath::new(name);
    let at = path.0.clone();
    model(move || {
        let events = suspended(&at);
        let emitting = events.clone();
        let emitter = loom::thread::spawn(move || {
            emitting.emit("ready", json!({})).unwrap();
            emitting.emit("receipt_policy", json!({})).unwrap();
        });
        if stale {
            let (mut repair, dropped) = {
                let mut log = file(&events).lock().unwrap();
                let suspension = log.suspension_mut().unwrap();
                (suspension.repair.take().unwrap(), suspension.dropped)
            };
            repair.make_ready().unwrap();
            let mut log = file(&events).lock().unwrap();
            log.suspension_mut().unwrap().dropped = dropped;
            assert!(events.out.resume(&mut log, repair).is_ok());
        } else {
            try_file(file(&events), &Arc::downgrade(&events.out));
        }
        emitter.join().unwrap();
        assert_every_number_told(&events, &at);
    });
}

#[test]
fn loom_suspension_a_try_races_two_records() {
    a_try_races_two_records("try", false);
}

#[test]
#[should_panic(expected = "the file lacks a number untold")]
fn loom_suspension_stale_count_mutant_fails() {
    a_try_races_two_records("stale", true);
}

/// The journal's thread, a stop that asks for a try, then the end; or
/// (mutant) a stop that asks without a signal.
fn a_stop_asks_for_a_try(name: &str, silent: bool) {
    let path = JournalPath::new(name);
    let at = path.0.clone();
    model(move || {
        let events = suspended(&at);
        let attended = file(&events).clone();
        let out = Arc::downgrade(&events.out);
        let attendant = loom::thread::spawn(move || attend(&attended, &out));
        if silent {
            let mut log = file(&events).lock().unwrap();
            log.suspension_mut().unwrap().now = true;
            while log.suspension_mut().is_some() {
                log = file(&events).changed.wait(log).unwrap();
            }
        } else {
            try_now(file(&events));
        }
        assert!(file(&events).lock().unwrap().suspension_mut().is_none());
        assert_every_number_told(&events, &at);
        file(&events).lock().unwrap().closing = true;
        file(&events).changed.notify_all();
        attendant.join().unwrap();
    });
}

#[test]
fn loom_suspension_a_stop_asks_for_a_try() {
    a_stop_asks_for_a_try("stop", false);
}

#[test]
#[should_panic(expected = "lost signal")]
fn loom_suspension_silent_request_mutant_fails() {
    lost_signal(
        "events::suspension::loom_tests::loom_suspension_silent_request_mutant_fails",
        || a_stop_asks_for_a_try("silent", true),
    );
}
