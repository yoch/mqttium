//! What an orderly stop leaves to the next start.
//!
//! A stop commits only what the next start could not find out by itself: a
//! session that ends with its connection is erased by the next start, as
//! after a crash, and its end is not committed first. Each line of the table
//! below is one client. The executable is stopped by SIGTERM, or killed by
//! SIGKILL at the same place, started again on the same store, and asked by
//! each client whether its session is still there, and by a subscriber which
//! Wills were published. The table holds in the three storage modes.
//!
//! | The client at the stop | Next start alone | Committed by the stop |
//! | - | - | - |
//! | expiry 0, cut | erases the session | no |
//! | expiry 0, DISCONNECT 0x00 | the same | no |
//! | expiry 0, its CONNECT not answered | the same | no |
//! | expiry 0, another CONNECT of the client waits for its end | the same | yes: it is given to the store as in service |
//! | expiry 0 and a Will, cut or DISCONNECT 0x04 | erases, publishes the Will | no |
//! | never expires, with a Will, cut | keeps, publishes the Will | no |
//! | expiry 0 and a Will, DISCONNECT 0x00 | would publish the Will | yes: it is cancelled |
//! | finite expiry, cut | would count it from the start | yes: it is counted from the stop |
//! | finite expiry, DISCONNECT with expiry 0 | would keep the session | yes: it ends |
//! | never expires, cut | keeps the session | nothing to commit |
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;

const WAIT: Duration = Duration::from_secs(60);
const NEVER: u32 = u32::MAX;
/// A finite expiry no run of the table reaches. The instant it is counted
/// from is read in the store by
/// `a_stop_commits_no_end_the_next_start_finds_by_itself`.
const FINITE: u32 = 600;

/// How a client leaves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leaves {
    /// The stop, or the kill, cuts it.
    Cut,
    /// It sends this DISCONNECT and reads the end of its stream.
    Disconnect(&'static [u8]),
}

const NORMAL: Leaves = Leaves::Disconnect(&[0xe0, 0]);
const WITH_WILL: Leaves = Leaves::Disconnect(&[0xe0, 1, 0x04]);
const EXPIRY_ZERO: Leaves = Leaves::Disconnect(&[0xe0, 7, 0, 5, 0x11, 0, 0, 0, 0]);

/// One line: the client, its expiry, whether it has a Will, how it leaves,
/// then what the next start shows after a stop, and after a kill that finds
/// every client still connected: whether its session is present, and whether
/// its Will was published.
struct Line {
    client: &'static str,
    expiry: u32,
    will: bool,
    leaves: Leaves,
    stopped: (bool, bool),
    killed: (bool, bool),
}

const fn line(
    client: &'static str,
    (expiry, will): (u32, bool),
    leaves: Leaves,
    stopped: (bool, bool),
    killed: (bool, bool),
) -> Line {
    Line {
        client,
        expiry,
        will,
        leaves,
        stopped,
        killed,
    }
}

const GONE: (bool, bool) = (false, false);
const GONE_WITH_WILL: (bool, bool) = (false, true);
const KEPT: (bool, bool) = (true, false);
const KEPT_WITH_WILL: (bool, bool) = (true, true);

const TABLE: &[Line] = &[
    // The next start finds these by itself: a kill leaves the same.
    line("zero-cut", (0, false), Leaves::Cut, GONE, GONE),
    line("zero-left", (0, false), NORMAL, GONE, GONE),
    line(
        "zero-will-cut",
        (0, true),
        Leaves::Cut,
        GONE_WITH_WILL,
        GONE_WITH_WILL,
    ),
    line(
        "zero-will-asked",
        (0, true),
        WITH_WILL,
        GONE_WITH_WILL,
        GONE_WITH_WILL,
    ),
    line("never-cut", (NEVER, false), Leaves::Cut, KEPT, KEPT),
    line(
        "never-will-cut",
        (NEVER, true),
        Leaves::Cut,
        KEPT_WITH_WILL,
        KEPT_WITH_WILL,
    ),
    line("finite-cut", (FINITE, false), Leaves::Cut, KEPT, KEPT),
    // It would not find these: the stop commits them.
    line("zero-will-left", (0, true), NORMAL, GONE, GONE_WITH_WILL),
    line("finite-lowered", (FINITE, false), EXPIRY_ZERO, GONE, KEPT),
];

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Broker {
    child: Child,
    address: SocketAddr,
    events: PathBuf,
}

impl Broker {
    fn start(directory: &Path, label: &str, mode: &[&str]) -> Self {
        let events = directory.join(format!("{label}.jsonl"));
        // An opening waits for the medium, which other suites share.
        let patient = directory.join("patient.conf");
        std::fs::write(&patient, "mqttiumd_connect_timeout 60\n").unwrap();
        let mut child = broker_command(env!("CARGO_BIN_EXE_mqttiumd"))
            .arg("-c")
            .arg(&patient)
            .arg("--db")
            .arg(directory.join("store.sqlite"))
            .args(["--listen", "127.0.0.1:0", "--event-level", "audit"])
            .arg("--events")
            .arg(&events)
            .args(mode)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let address = ready
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.trim_end_matches(',').parse().ok())
            .unwrap_or_else(|| panic!("unexpected readiness line: {ready:?}"));
        Self {
            child,
            address,
            events,
        }
    }

    fn records(&self, kind: &str) -> Vec<serde_json::Value> {
        journal::journal_file_text(&self.events)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|record| record["kind"] == kind)
            .collect()
    }

    /// Sends `signal`, waits for the process to end, and returns its status.
    fn end(&mut self, signal: Signal) -> std::process::ExitStatus {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, signal).unwrap();
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "the broker did not end");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn send(stream: &mut TcpStream, first: u8, body: &[u8]) {
    let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
    assert!(body.len() < 128, "a remaining length of one byte");
    packet.extend_from_slice(body);
    stream.write_all(&packet).unwrap();
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut head = [0; 2];
    stream.read_exact(&mut head)?;
    assert!(head[1] < 128, "a remaining length of one byte");
    let mut body = vec![0; usize::from(head[1])];
    stream.read_exact(&mut body)?;
    Ok((head[0], body))
}

/// Opens a connection and sends a CONNECT of MQTT 5 with Clean Start 0.
fn dial(address: SocketAddr, client: &str, expiry: u32, will: bool) -> TcpStream {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_nodelay(true).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let mut body = Vec::new();
    text("MQTT", &mut body);
    // Will Flag and Will QoS 1; no Keep Alive.
    body.extend_from_slice(&[5, if will { 0x0c } else { 0 }, 0, 0, 5, 0x11]);
    body.extend_from_slice(&expiry.to_be_bytes());
    text(client, &mut body);
    if will {
        body.push(0);
        text(&format!("will/{client}"), &mut body);
        text("lost", &mut body);
    }
    send(&mut stream, 0x10, &body);
    stream
}

/// The same, answered: the stream and Session Present.
fn connect(address: SocketAddr, client: &str, expiry: u32, will: bool) -> (TcpStream, bool) {
    let mut stream = dial(address, client, expiry, will);
    let (first, connack) = read_frame(&mut stream).unwrap();
    assert_eq!((first, connack[1]), (0x20, 0), "CONNACK of {client}");
    (stream, connack[0] == 1)
}

fn subscribe(stream: &mut TcpStream, filter: &str) {
    let mut body = vec![0, 1, 0];
    text(filter, &mut body);
    body.push(1);
    send(stream, 0x82, &body);
    let (first, suback) = read_frame(stream).unwrap();
    assert_eq!((first, suback.last()), (0x90, Some(&1)), "SUBACK");
}

fn leave(mut stream: TcpStream, disconnect: &[u8]) {
    stream.write_all(disconnect).unwrap();
    assert_eq!(stream.read(&mut [0; 1]).unwrap(), 0, "the stream ends");
}

/// The Wills `watcher` received since it left, each by its client's name.
/// A client opens a session only once its earlier Will is published: after
/// every client came back, the one published last shows that no other comes.
fn published_wills(address: SocketAddr) -> Vec<String> {
    let (mut watcher, present) = connect(address, "watcher", NEVER, false);
    assert!(present, "the watcher's session outlives every end");
    let (mut last, _) = connect(address, "last", 0, false);
    let mut body = Vec::new();
    text("will/last", &mut body);
    body.extend_from_slice(&[0, 9, 0]);
    send(&mut last, 0x32, &body);
    let mut wills = Vec::new();
    loop {
        let (first, body) = read_frame(&mut watcher).unwrap();
        if first == 0x40 {
            continue;
        }
        assert_eq!(first & 0xf0, 0x30, "a PUBLISH");
        let end = 2 + usize::from(body[1]);
        let topic = std::str::from_utf8(&body[2..end]).unwrap();
        send(&mut watcher, 0x40, &body[end..end + 2]);
        match topic.strip_prefix("will/").unwrap() {
            "last" => return wills,
            client => wills.push(client.to_owned()),
        }
    }
}

/// Every client of the table connected, one more whose CONNECT is not
/// answered when the process ends by `signal`, and one whose session another
/// connection takes over then; what each finds at the next start, compared
/// with its line.
fn table(name: &str, mode: &[&str], signal: Signal) {
    let stopped = signal == Signal::SIGTERM;
    let directory = Directory(std::env::temp_dir().join(format!(
        "mqttiumd-stop-{name}-{stopped}-{}",
        std::process::id()
    )));
    let _ = std::fs::remove_dir_all(&directory.0);
    std::fs::create_dir_all(&directory.0).unwrap();
    let mut broker = Broker::start(&directory.0, "first", mode);
    let (mut watcher, _) = connect(broker.address, "watcher", NEVER, false);
    subscribe(&mut watcher, "will/#");
    leave(watcher, &[0xe0, 0]);
    let mut clients: Vec<_> = TABLE
        .iter()
        .map(|line| {
            let (mut stream, _) = connect(broker.address, line.client, line.expiry, line.will);
            subscribe(&mut stream, line.client);
            Some(stream)
        })
        .collect();
    if mode.contains(&"volatile") && !stopped {
        // The place of the kill, in memory: right after an image, which a
        // change made once the clients are there brings.
        let images = || broker.records("volatile_snapshot_saved").len();
        let (before, deadline) = (images(), Instant::now() + WAIT);
        drop(connect(broker.address, "one-more", NEVER, false));
        while images() == before {
            assert!(Instant::now() < deadline, "no image was saved");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    if stopped {
        for (line, client) in TABLE.iter().zip(&mut clients) {
            if let Leaves::Disconnect(packet) = line.leaves {
                leave(client.take().unwrap(), packet);
            }
        }
    }
    let taken_over = connect(broker.address, "zero-taken-over", 0, false);
    let unanswered =
        ["zero-unanswered", "zero-taken-over"].map(|client| dial(broker.address, client, 0, false));
    let status = broker.end(signal);
    assert_eq!(status.success(), stopped, "{status}");
    drop((unanswered, taken_over, clients));

    let broker = Broker::start(&directory.0, "second", mode);
    let found: Vec<_> = TABLE
        .iter()
        .map(|line| {
            let (_, present) = connect(broker.address, line.client, line.expiry, false);
            (line, present)
        })
        .collect();
    for client in ["zero-unanswered", "zero-taken-over"] {
        let (_, present) = connect(broker.address, client, 0, false);
        assert!(!present, "{client}");
    }
    let wills = published_wills(broker.address);
    let mut wrong = Vec::new();
    for (line, present) in found {
        let published = wills.iter().filter(|client| *client == line.client).count();
        let expected = if stopped { line.stopped } else { line.killed };
        if (present, published) != (expected.0, usize::from(expected.1)) {
            wrong.push(format!(
                "{}: present {present}, Will published {published} times, expected {expected:?}",
                line.client
            ));
        }
    }
    assert!(wrong.is_empty(), "{name}, {signal}: {wrong:#?}");
}

const DURABLE: &[&str] = &["--storage-mode", "durable"];
const LOG: &[&str] = &["--storage-mode", "log"];
const VOLATILE: &[&str] = &["--storage-mode", "volatile", "--snapshot-interval", "1"];

/// The broker under test. `MQTTIUMD_TEST_BROKER_ARGS` (whitespace-separated)
/// is put first on its command line, so that the same suite runs in another
/// configuration, such as the single-owner mode (`--io-threads 0`).
fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}

#[test]
fn a_durable_stop_leaves_what_the_table_says() {
    table("durable", DURABLE, Signal::SIGTERM);
}

#[test]
fn a_durable_kill_leaves_what_the_table_says() {
    table("durable", DURABLE, Signal::SIGKILL);
}

#[test]
fn a_log_stop_leaves_what_the_table_says() {
    table("log", LOG, Signal::SIGTERM);
}

#[test]
fn a_log_kill_leaves_what_the_table_says() {
    table("log", LOG, Signal::SIGKILL);
}

#[test]
fn a_volatile_stop_leaves_what_the_table_says() {
    table("volatile", VOLATILE, Signal::SIGTERM);
}

#[test]
fn a_volatile_kill_leaves_what_the_table_says() {
    table("volatile", VOLATILE, Signal::SIGKILL);
}
