//! A journal file that refuses its writes, or that a program which rotates
//! logs moves away, while the broker serves, read from outside: the
//! executable, its journal file, its standard error and its clients.
//!
//! The refusals are the kernel's: the running broker is given a file size
//! limit (`RLIMIT_FSIZE`) a few bytes past what its journal holds, so the
//! next record is cut in its middle and every later one is refused, as on a
//! full disk. The store is in memory: the journal is the only file the
//! broker writes. Raising the limit gives the room back.
#![cfg(target_os = "linux")]
use crate::journal;
use crate::support::{Broker, Client};

use nix::sys::signal::Signal;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Far more than any step takes on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(60);

struct Journal {
    process: Broker,
    /// What standard error received so far.
    stderr: Arc<Mutex<String>>,
}

impl Journal {
    /// A broker of the configuration `log`, serving anonymous clients from
    /// memory, its journal in `journal.jsonl`.
    fn start(name: &str, log: &str) -> Self {
        static SERIAL: AtomicU32 = AtomicU32::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-journal-refused-{name}-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("mosquitto.conf"),
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest file journal.jsonl\n{log}"
            ),
        )
        .unwrap();
        // The signal the kernel sends with such a refusal ends a process
        // that does not ignore it; a full disk sends none.
        let mut child = Command::new("sh")
            .current_dir(&directory)
            .args(["-c", "trap '' XFSZ; exec \"$0\" -c mosquitto.conf"])
            .arg(env!("CARGO_BIN_EXE_mqttiumd"))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = Arc::new(Mutex::new(String::new()));
        let (said, mut pipe) = (stderr.clone(), child.stderr.take().unwrap());
        std::thread::spawn(move || {
            let mut buffer = [0_u8; 4096];
            while let Ok(read @ 1..) = pipe.read(&mut buffer) {
                said.lock()
                    .unwrap()
                    .push_str(std::str::from_utf8(&buffer[..read]).unwrap());
            }
        });
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("unexpected readiness line: {line:?}"));
        Self {
            process: Broker::new(child, address).in_dir(directory, false),
            stderr,
        }
    }

    fn journal(&self) -> PathBuf {
        self.process.dir().join("journal.jsonl")
    }

    /// The broker's file size limit, in bytes, or none.
    fn limit_files(&self, bytes: Option<u64>) {
        let limit = bytes.map_or("unlimited".to_owned(), |bytes| bytes.to_string());
        let status = Command::new("prlimit")
            .args(["--pid", &self.process.child.id().to_string()])
            .arg(format!("--fsize={limit}:"))
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// The records of the journal file: every line of it is one, whole.
    fn filed(&self) -> Vec<Value> {
        rows(&journal::journal_file_text(self.journal()))
    }

    /// The records standard error received.
    fn said(&self) -> Vec<Value> {
        let text = self.stderr.lock().unwrap().clone();
        let whole = text.rfind('\n').map_or(0, |end| end + 1);
        let records: Vec<&str> = text[..whole]
            .lines()
            .filter(|line| line.starts_with('{'))
            .collect();
        rows(&records.join("\n"))
    }

    /// Waits for the process to end.
    fn ended(&mut self) -> ExitStatus {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(status) = self.process.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the broker did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn signal(&self, signal: Signal) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.process.child.id()).unwrap());
        nix::sys::signal::kill(pid, signal).unwrap();
    }

    fn stop(&mut self) -> ExitStatus {
        self.signal(Signal::SIGINT);
        self.ended()
    }
}

fn rows(text: &str) -> Vec<Value> {
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|error| panic!("{error}: {line}")))
        .collect()
}

fn seq(row: &Value) -> u64 {
    row["seq"].as_str().unwrap().parse().unwrap()
}

fn number(value: &Value) -> u64 {
    value
        .as_str()
        .unwrap_or_else(|| panic!("{value}"))
        .parse()
        .unwrap()
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while !done() {
        assert!(Instant::now() < deadline, "never: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A client of MQTT 3.1.1, each packet written by hand.
impl Client {
    fn connect_journal(address: SocketAddr, id: &str) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        stream.set_nodelay(true).unwrap();
        let mut client = Self {
            stream,
            level: 4,
            session_present: false,
        };
        let mut body = b"\x00\x04MQTT\x04\x02\x00\x00\x00".to_vec();
        body.push(u8::try_from(id.len()).unwrap());
        body.extend_from_slice(id.as_bytes());
        client.send_journal(0x10, &body);
        assert_eq!(client.read_journal_packet(), (0x20, vec![0, 0]));
        client
    }

    fn send_journal(&mut self, first: u8, body: &[u8]) {
        let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
        packet.extend_from_slice(body);
        self.stream.write_all(&packet).unwrap();
    }

    fn read_journal_packet(&mut self) -> (u8, Vec<u8>) {
        crate::support::read_short(&mut self.stream)
    }

    /// Publishes `text` at QoS 1 and waits for its acknowledgement.
    fn publish_journal(&mut self, text: &str) {
        let mut body = b"\x00\x01t\x00\x07".to_vec();
        body.extend_from_slice(text.as_bytes());
        self.send_journal(0x32, &body);
        assert_eq!(self.read_journal_packet(), (0x40, vec![0, 7]));
    }

    /// The next message received, acknowledged.
    fn message(&mut self) -> String {
        let (first, body) = self.read_journal_packet();
        assert_eq!(first & 0xF6, 0x32, "{body:?}");
        self.send_journal(0x40, &body[3..5]);
        String::from_utf8(body[5..].to_vec()).unwrap()
    }
}

/// A subscriber and a publisher, one message already through.
fn a_pair(broker: &Journal) -> (Client, Client) {
    let mut subscriber = Client::connect_journal(broker.process.addr, "subscriber");
    subscriber.send_journal(0x82, b"\x00\x01\x00\x01t\x01");
    assert_eq!(subscriber.read_journal_packet(), (0x90, vec![0, 1, 1]));
    let mut publisher = Client::connect_journal(broker.process.addr, "publisher");
    publisher.publish_journal("before");
    assert_eq!(subscriber.message(), "before");
    (subscriber, publisher)
}

/// Leaves the journal room for `more` bytes: less than a record.
fn fill(broker: &Journal, more: u64) {
    // The records of what the clients did are all written.
    let length = || std::fs::metadata(broker.journal()).unwrap().len();
    let mut before = length();
    until("a quiet journal", || {
        std::thread::sleep(Duration::from_millis(1500));
        let now = length();
        std::mem::replace(&mut before, now) == now
    });
    broker.limit_files(Some(before + more));
}

fn dropped(rows: &[Value], state: &str) -> Vec<Value> {
    rows.iter()
        .filter(|row| row["kind"] == "events_dropped" && row["details"]["state"] == state)
        .cloned()
        .collect()
}

/// The file has room again: waits until it says that it is written again.
fn give_room(broker: &Journal) {
    broker.limit_files(None);
    until("the file written again", || {
        !dropped(&broker.filed(), "resumed").is_empty()
    });
}

/// A full journal file ends nothing, whether each message has records or
/// not: clients come and go, messages are delivered, and standard error is
/// told once. The records wait: once there is room the file has every one of
/// them, once and in order, and says since when they waited.
#[test]
fn the_broker_serves_while_its_journal_is_full_and_the_file_has_every_record_after() {
    for log in [
        "log_type information\n",
        "log_type information\nlog_dest stderr\n",
        "log_type all\n",
    ] {
        let mut broker = Journal::start("full", log);
        let (mut subscriber, mut publisher) = a_pair(&broker);
        fill(&broker, 60);
        for round in 0..20 {
            // Each connection has records of its own.
            drop(Client::connect_journal(
                broker.process.addr,
                &format!("passing-{round}"),
            ));
            publisher.publish_journal(&format!("during {round}"));
            assert_eq!(subscriber.message(), format!("during {round}"));
        }
        until("a warning on standard error", || {
            !dropped(&broker.said(), "suspended").is_empty()
        });
        // Longer than two tries of the file: neither warns again.
        std::thread::sleep(Duration::from_millis(2500));
        let warnings = dropped(&broker.said(), "suspended");
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0]["details"]["sink"], "file");
        assert_eq!(warnings[0]["details"]["cause"], "EFBIG");

        give_room(&broker);
        publisher.publish_journal("after");
        assert_eq!(subscriber.message(), "after");
        drop(Client::connect_journal(
            broker.process.addr,
            "passing-after",
        ));
        drop((subscriber, publisher));
        assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());

        let filed = broker.filed();
        let whole = std::fs::read_to_string(broker.journal()).unwrap();
        assert!(whole.ends_with('\n'), "the file ends within a line");
        for (index, row) in filed.iter().enumerate() {
            assert_eq!(seq(row), index as u64 + 1, "{row}");
        }
        assert_eq!(dropped(&filed, "suspended").len(), 1);
        let resumed = dropped(&filed, "resumed");
        assert_eq!(resumed.len(), 1, "{resumed:?}");
        assert_eq!(resumed[0]["details"]["dropped"], "0");
        assert_eq!(resumed[0]["details"]["since_seq"], resumed[0]["seq"]);
        assert!(resumed[0]["details"]["since_ms"].as_u64().unwrap() >= 2000);
        let last = filed.last().unwrap();
        assert_eq!(last["kind"], "stopped");
        assert_eq!(last["details"].get("events_lost"), None);
        // Another destination received every record, in order.
        if log.contains("stderr") {
            until("the last record on standard error", || {
                broker.said().last() == Some(last)
            });
            assert_eq!(broker.said(), filed);
        }
    }
}

/// The records that find no room in the queue of a full file
/// (`mqttiumd_events_queue_bytes`) are counted, and the file's first record
/// after them says how many it lacks: those numbers and no others.
#[test]
fn what_the_queue_of_a_full_journal_has_no_room_for_is_counted() {
    let mut broker = Journal::start(
        "queue",
        "log_type information\nmqttiumd_events_queue_bytes 65536\n",
    );
    let pair = a_pair(&broker);
    fill(&broker, 60);
    // Four records at least for each, of 150 bytes at least.
    for round in 0..200 {
        drop(Client::connect_journal(
            broker.process.addr,
            &format!("passing-{round}"),
        ));
    }
    give_room(&broker);
    drop(Client::connect_journal(
        broker.process.addr,
        "passing-after",
    ));
    drop(pair);
    assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());

    let filed = broker.filed();
    let resumed = filed
        .iter()
        .position(|row| row["details"]["state"] == "resumed")
        .unwrap();
    let details = &filed[resumed]["details"];
    let lost = number(&details["dropped"]);
    assert!(lost > 0, "{details}");
    assert_eq!(details["cause"], "EFBIG");
    assert_eq!(number(&details["since_seq"]) + lost, seq(&filed[resumed]));
    for (index, pair) in filed.windows(2).enumerate() {
        let gap = if index + 1 == resumed { lost } else { 0 };
        assert_eq!(seq(&pair[1]), seq(&pair[0]) + 1 + gap, "{}", pair[1]);
    }
    let by_kind: BTreeMap<String, u64> = filed[resumed + 1]["details"]["counts"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(kind, count)| (kind.clone(), number(count)))
        .collect();
    assert_eq!(by_kind.values().sum::<u64>(), lost, "{by_kind:?}");
    assert!(by_kind["connection_opened_lost"] > 0, "{by_kind:?}");
    let last = filed.last().unwrap();
    assert_eq!(last["kind"], "stopped");
    assert_eq!(number(&last["details"]["events_lost"]), lost);
}

/// A journal still full at the stop: the run ends well, and its last
/// record, which the file cannot take, goes to standard error with the
/// number of lines the file lacks.
#[test]
fn a_run_stopped_with_its_journal_full_says_so() {
    let mut broker = Journal::start("stop", "log_type information\n");
    let (subscriber, publisher) = a_pair(&broker);
    fill(&broker, 60);
    drop((subscriber, publisher));
    assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());
    until("the last record", || {
        broker
            .said()
            .last()
            .is_some_and(|row| row["kind"] == "stopped")
    });
    let last = broker.said().pop().unwrap();
    assert!(number(&last["details"]["events_lost"]) >= 2, "{last}");
    let filed = broker.filed();
    assert!(filed.iter().all(|row| row["kind"] != "stopped"));
    let whole = std::fs::read_to_string(broker.journal()).unwrap();
    assert!(whole.ends_with('\n'), "the file ends within a line");
}

/// At `mqttiumd_event_level audit` every record is owed: the run ends at the
/// first the file refuses, without a clean stop.
#[test]
fn at_audit_a_full_journal_ends_the_run() {
    let mut broker = Journal::start("audit", "mqttiumd_event_level audit\n");
    let _pair = a_pair(&broker);
    fill(&broker, 60);
    let _passing = TcpStream::connect(broker.process.addr).unwrap();
    assert_eq!(broker.ended().code(), Some(2));
    until("the refusal on standard error", || {
        broker
            .stderr
            .lock()
            .unwrap()
            .contains("mqttiumd refused: {\"details\":{\"code\":\"events_unavailable\"}}")
    });
    assert!(broker.filed().iter().all(|row| row["kind"] != "stopped"));
}

/// `logrotate` with the lines of a Mosquitto package: it moves the file, or
/// a person removes it, and SIGHUP follows, or SIGRTMIN, on which Mosquitto
/// opens its logs again and nothing more. The next records are in a new
/// file, the moved one is not touched any more, and no record is missing.
#[test]
fn a_journal_moved_away_is_left_at_the_next_sighup() {
    for (log, kept, hangup) in [
        ("log_type warning\n", true, true),
        ("log_type all\n", true, true),
        ("log_type all\n", false, true),
        ("log_type all\n", true, false),
    ] {
        let mut broker = Journal::start("moved", log);
        drop(Client::connect_journal(broker.process.addr, "before"));
        until("the client in the journal", || {
            let filed = broker.filed();
            filed.iter().any(|row| row["kind"] == "connection_closed")
        });
        let moved = broker.process.dir().join("journal.jsonl.1");
        if kept {
            std::fs::rename(broker.journal(), &moved).unwrap();
        } else {
            std::fs::remove_file(broker.journal()).unwrap();
        }
        if hangup {
            broker.signal(Signal::SIGHUP);
            until("the reload in a file at the path", || {
                let filed = std::fs::read_to_string(broker.journal()).unwrap_or_default();
                filed.contains("policy_reload_completed")
            });
        } else {
            let (signal, pid) = (nix::libc::SIGRTMIN(), broker.process.child.id());
            let kill = std::process::Command::new("kill")
                .args([format!("-{signal}"), pid.to_string()])
                .status();
            assert!(kill.unwrap().success());
            until("a file at the path", || broker.journal().exists());
        }
        let before = std::fs::read_to_string(&moved).unwrap_or_default();
        drop(Client::connect_journal(broker.process.addr, "after"));
        assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());

        let filed = broker.filed();
        assert_eq!(filed.last().unwrap()["kind"], "stopped");
        assert!(!broker.process.dir().join("journal.jsonl.previous").exists());
        let first = if kept {
            assert!(before.ends_with('\n'), "the moved file ends within a line");
            assert_eq!(std::fs::read_to_string(&moved).unwrap(), before);
            1
        } else {
            seq(&filed[0])
        };
        for (row, expected) in rows(&before).iter().chain(&filed).zip(first..) {
            assert_eq!(seq(row), expected, "{row}");
        }
    }
}

/// The file moved away and no signal sent: at its size limit the journal
/// goes on in a new file, and the broker serves.
#[test]
fn a_journal_moved_away_without_a_signal_ends_nothing() {
    for log in ["log_type all\n", "mqttiumd_event_level audit\n"] {
        let log = format!("{log}mqttiumd_events_max_bytes 1048576\n");
        let mut broker = Journal::start("moved-unsaid", &log);
        let moved = broker.process.dir().join("journal.jsonl.1");
        std::fs::rename(broker.journal(), &moved).unwrap();
        until("a new file at the path", || {
            drop(Client::connect_journal(broker.process.addr, "passing"));
            broker.journal().exists()
        });
        drop(Client::connect_journal(broker.process.addr, "after"));
        assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());
        let filed = broker.filed();
        assert_eq!(filed[0]["kind"], "log_rotated");
        assert!(dropped(&filed, "suspended").is_empty());
        let all = [rows(&std::fs::read_to_string(&moved).unwrap()), filed].concat();
        for (row, expected) in all.iter().zip(1..) {
            assert_eq!(seq(row), expected, "{row}");
        }
    }
}
