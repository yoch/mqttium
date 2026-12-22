//! A journal file that refuses its writes while the broker serves, read
//! from outside: the executable, its journal file, its standard error and
//! two clients.
//!
//! The kernel refuses the writes: the running broker is given a file size
//! limit (`RLIMIT_FSIZE`) a few bytes past what its journal holds, so the
//! next record is cut in its middle and every later one is refused, as on a
//! full disk. The store is in memory: the journal is the only file the
//! broker writes. Raising the limit gives the room back.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Far more than any step takes on a loaded machine.
const PATIENCE: Duration = Duration::from_secs(60);

struct Broker {
    child: Child,
    address: SocketAddr,
    directory: PathBuf,
    /// What standard error received so far.
    stderr: Arc<Mutex<String>>,
}

impl Broker {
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
            child,
            address,
            directory,
            stderr,
        }
    }

    fn journal(&self) -> PathBuf {
        self.directory.join("journal.jsonl")
    }

    /// The broker's file size limit, in bytes, or none.
    fn limit_files(&self, bytes: Option<u64>) {
        let limit = bytes.map_or("unlimited".to_owned(), |bytes| bytes.to_string());
        let status = Command::new("prlimit")
            .args(["--pid", &self.child.id().to_string()])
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
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the broker did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn stop(&mut self) -> ExitStatus {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        self.ended()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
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
struct Client(TcpStream);

impl Client {
    fn connect(address: SocketAddr, id: &str) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        stream.set_nodelay(true).unwrap();
        let mut client = Self(stream);
        let mut body = b"\x00\x04MQTT\x04\x02\x00\x00\x00".to_vec();
        body.push(u8::try_from(id.len()).unwrap());
        body.extend_from_slice(id.as_bytes());
        client.send(0x10, &body);
        assert_eq!(client.receive(), (0x20, vec![0, 0]));
        client
    }

    fn send(&mut self, first: u8, body: &[u8]) {
        let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
        packet.extend_from_slice(body);
        self.0.write_all(&packet).unwrap();
    }

    fn receive(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0_u8; 2];
        self.0.read_exact(&mut head).unwrap();
        assert!(head[1] < 128, "a packet longer than any this test expects");
        let mut body = vec![0; usize::from(head[1])];
        self.0.read_exact(&mut body).unwrap();
        (head[0], body)
    }

    /// Publishes `text` at QoS 1 and waits for its acknowledgement.
    fn publish(&mut self, text: &str) {
        let mut body = b"\x00\x01t\x00\x07".to_vec();
        body.extend_from_slice(text.as_bytes());
        self.send(0x32, &body);
        assert_eq!(self.receive(), (0x40, vec![0, 7]));
    }

    /// The next message received, acknowledged.
    fn message(&mut self) -> String {
        let (first, body) = self.receive();
        assert_eq!(first & 0xF6, 0x32, "{body:?}");
        self.send(0x40, &body[3..5]);
        String::from_utf8(body[5..].to_vec()).unwrap()
    }
}

/// A subscriber and a publisher, one message already through.
fn a_pair(broker: &Broker) -> (Client, Client) {
    let mut subscriber = Client::connect(broker.address, "subscriber");
    subscriber.send(0x82, b"\x00\x01\x00\x01t\x01");
    assert_eq!(subscriber.receive(), (0x90, vec![0, 1, 1]));
    let mut publisher = Client::connect(broker.address, "publisher");
    publisher.publish("before");
    assert_eq!(subscriber.message(), "before");
    (subscriber, publisher)
}

/// Leaves the journal room for `more` bytes: less than a record.
fn fill(broker: &Broker, more: u64) {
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

/// At `ops` a full journal file ends nothing: clients come and go, messages
/// are delivered, standard error is told once, and once there is room the
/// file goes on, its first record saying what it lacks and since when. No
/// line of it is cut and no record is in it twice.
#[test]
fn at_ops_the_broker_serves_while_its_journal_is_full_and_writes_again_after() {
    for log in ["", "log_dest stderr\n"] {
        let mut broker = Broker::start("ops", &format!("log_type information\n{log}"));
        let (mut subscriber, mut publisher) = a_pair(&broker);
        fill(&broker, 60);
        for round in 0..20 {
            // Each connection has records of its own.
            drop(Client::connect(broker.address, &format!("passing-{round}")));
            publisher.publish(&format!("during {round}"));
            assert_eq!(subscriber.message(), format!("during {round}"));
        }
        let suspended = |rows: &[Value]| -> Vec<Value> {
            rows.iter()
                .filter(|row| row["kind"] == "events_dropped")
                .cloned()
                .collect()
        };
        until("a warning on standard error", || {
            !suspended(&broker.said()).is_empty()
        });
        // Longer than two tries of the file: neither warns again.
        std::thread::sleep(Duration::from_millis(2500));
        let warnings = suspended(&broker.said());
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0]["details"]["sink"], "file");
        assert_eq!(warnings[0]["details"]["state"], "suspended");
        assert_eq!(warnings[0]["details"]["cause"], "EFBIG");

        let last_before = seq(broker.filed().last().unwrap());
        broker.limit_files(None);
        until("the file written again", || {
            broker
                .filed()
                .last()
                .is_some_and(|row| seq(row) > last_before)
        });
        publisher.publish("after");
        assert_eq!(subscriber.message(), "after");
        drop(Client::connect(broker.address, "passing-after"));
        drop((subscriber, publisher));
        assert!(broker.stop().success(), "{}", broker.stderr.lock().unwrap());

        let filed = broker.filed();
        let whole = std::fs::read_to_string(broker.journal()).unwrap();
        assert!(whole.ends_with('\n'), "the file ends within a line");
        let resumed = filed
            .iter()
            .position(|row| seq(row) > last_before)
            .expect("a record after the suspension");
        let first = &filed[resumed];
        assert_eq!(first["kind"], "events_dropped", "{first}");
        assert_eq!(first["details"]["sink"], "file");
        assert_eq!(first["details"]["state"], "resumed");
        assert_eq!(number(&first["details"]["since_seq"]), last_before + 1);
        assert!(first["details"]["since_ms"].as_u64().unwrap() >= 2000);
        // The numbers the file lacks are those it says, and no others.
        let lost = number(&first["details"]["dropped"]);
        assert!(lost >= 40, "{first}");
        assert_eq!(seq(first), last_before + 1 + lost);
        for pair in filed.windows(2) {
            let gap = if seq(&pair[1]) == seq(first) { lost } else { 0 };
            assert_eq!(seq(&pair[1]), seq(&pair[0]) + 1 + gap, "{}", pair[1]);
        }
        let by_kind: BTreeMap<String, u64> = filed[resumed + 1]["details"]["counts"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(kind, count)| (kind.clone(), number(count)))
            .collect();
        assert_eq!(by_kind.values().sum::<u64>(), lost, "{by_kind:?}");
        assert!(by_kind["connection_opened_lost"] >= 20, "{by_kind:?}");
        let last = filed.last().unwrap();
        assert_eq!(last["kind"], "stopped");
        assert_eq!(number(&last["details"]["events_lost"]), lost);
        assert!(
            filed[resumed..]
                .iter()
                .any(|row| row["kind"] == "connection_opened"),
            "nothing recorded after the suspension"
        );
        // Another destination received every record, in order.
        if !log.is_empty() {
            let said = broker.said();
            assert!(
                said.windows(2)
                    .all(|pair| seq(&pair[1]) == seq(&pair[0]) + 1),
                "{said:?}"
            );
            assert_eq!(seq(said.last().unwrap()), seq(last));
        }
    }
}

/// A journal still full at the stop: the run ends well, and its last
/// record, which the file cannot take, goes to standard error with the
/// number of lines the file lacks.
#[test]
fn at_ops_a_run_stopped_with_its_journal_full_says_so() {
    let mut broker = Broker::start("stop", "log_type information\n");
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

/// At `audit` every record is owed: the run ends at the first the file
/// refuses, without a clean stop.
#[test]
fn at_audit_a_full_journal_ends_the_run() {
    let mut broker = Broker::start("audit", "log_type all\n");
    let _pair = a_pair(&broker);
    fill(&broker, 60);
    let _passing = TcpStream::connect(broker.address).unwrap();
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
