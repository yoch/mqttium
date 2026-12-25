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
//!
//! The next start may be in another storage mode: it finds what a start in
//! the same mode would.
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
        Self::try_start(directory, label, mode)
            .unwrap_or_else(|refused| panic!("{label}: no readiness line: {refused:?}"))
    }

    /// The broker, or the status and the text of one that refuses to start.
    fn try_start(
        directory: &Path,
        label: &str,
        mode: &[&str],
    ) -> Result<Self, (Option<i32>, String)> {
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
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let mut errors = child.stderr.take().unwrap();
        let address = ready
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.trim_end_matches(',').parse().ok());
        let Some(address) = address else {
            let mut text = String::new();
            errors.read_to_string(&mut text).unwrap();
            return Err((child.wait().unwrap().code(), text));
        };
        std::thread::spawn(move || std::io::copy(&mut errors, &mut std::io::stderr()));
        Ok(Self {
            child,
            address,
            events,
        })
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

/// Nothing writes a snapshot but a stop.
const SNAPSHOT_AT_STOP: &[&str] = &["--storage-mode", "volatile", "--snapshot-interval", "3600"];
const MODES: [&[&str]; 3] = [LOG, DURABLE, SNAPSHOT_AT_STOP];
const SENT: [&str; 4] = ["before a clean stop", "one", "two", "three"];

/// A message at QoS 1, acknowledged.
fn publish(address: SocketAddr, message: &str) {
    let (mut publisher, _) = connect(address, "publisher", 0, false);
    let mut body = Vec::new();
    text("kept", &mut body);
    body.extend_from_slice(&[0, 9, 0]);
    body.extend_from_slice(message.as_bytes());
    send(&mut publisher, 0x32, &body);
    let (first, _) = read_frame(&mut publisher).unwrap();
    assert_eq!(first, 0x40, "PUBACK");
}

/// The messages that wait for the client that is away. It acknowledges none
/// but one sent now, which shows that no other comes.
fn waiting(address: SocketAddr) -> Vec<String> {
    let (mut away, present) = connect(address, "away", NEVER, false);
    assert!(present, "its session is kept");
    publish(address, "last");
    let mut messages = Vec::new();
    loop {
        let (first, body) = read_frame(&mut away).unwrap();
        assert_eq!(first & 0xf0, 0x30, "a PUBLISH");
        let id = 2 + "kept".len();
        let properties = usize::from(body[id + 2]);
        let message = String::from_utf8(body[id + 3 + properties..].to_vec()).unwrap();
        if message == "last" {
            send(&mut away, 0x40, &body[id..id + 2]);
            leave(away, &[0xe0, 0]);
            return messages;
        }
        messages.push(message);
    }
}

/// A message at QoS 2 under the identifier 7, retained and with a property,
/// for the session of `client`: its PUBREC, on a connection of its own.
fn exactly_once(address: SocketAddr, client: &str, dup: bool, message: &str) -> TcpStream {
    let (mut stream, _) = connect(address, client, NEVER, false);
    let mut body = Vec::new();
    text("kept", &mut body);
    // Content Type.
    body.extend_from_slice(&[0, 7, 4, 3, 0, 1, b't']);
    body.extend_from_slice(message.as_bytes());
    send(&mut stream, if dup { 0x3d } else { 0x35 }, &body);
    let answer = read_frame(&mut stream).unwrap();
    assert_eq!(answer, (0x50, vec![0, 7]), "PUBREC of {message}");
    stream
}

/// A client whose message waits for its PUBREL sends it again after a stop of the
/// broker: it is a copy. Then the client loses its state, and counts its
/// identifiers from the start again: its next message is stored for itself. The
/// first one is read from the rows, from the log or from the image.
#[test]
fn a_message_under_the_identifier_of_one_before_the_stop_is_stored_too() {
    for (name, mode, signal) in [
        ("durable-kill", DURABLE, Signal::SIGKILL),
        ("durable-stop", DURABLE, Signal::SIGTERM),
        ("log-kill", LOG, Signal::SIGKILL),
        ("log-stop", LOG, Signal::SIGTERM),
        ("volatile-stop", SNAPSHOT_AT_STOP, Signal::SIGTERM),
    ] {
        let directory = Directory(
            std::env::temp_dir().join(format!("mqttiumd-identifier-{name}-{}", std::process::id())),
        );
        std::fs::create_dir_all(&directory.0).unwrap();
        let mut broker = Broker::start(&directory.0, "first", mode);
        let (mut away, _) = connect(broker.address, "away", NEVER, false);
        subscribe(&mut away, "kept");
        leave(away, &[0xe0, 0]);
        let open = exactly_once(broker.address, "sender", false, "first");
        broker.end(signal);
        drop(open);
        let broker = Broker::start(&directory.0, "second", mode);
        drop(exactly_once(broker.address, "sender", true, "first"));
        let mut sender = exactly_once(broker.address, "sender", false, "second");
        send(&mut sender, 0x62, &[0, 7]);
        let answer = read_frame(&mut sender).unwrap();
        assert_eq!(answer, (0x70, vec![0, 7]), "{name}: PUBCOMP");
        assert_eq!(waiting(broker.address), ["first", "second"], "{name}");
    }
}

/// A store with the messages of `SENT` for a client that is away, the first
/// followed by a clean stop, the others by `signal`.
fn left_by(mode: &[&str], signal: Signal) -> Directory {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let directory = Directory(std::env::temp_dir().join(format!(
        "mqttiumd-mode-{}-{}",
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        std::process::id()
    )));
    std::fs::create_dir_all(&directory.0).unwrap();
    let mut broker = Broker::start(&directory.0, "first", mode);
    let (mut away, _) = connect(broker.address, "away", NEVER, false);
    subscribe(&mut away, "kept");
    leave(away, &[0xe0, 0]);
    publish(broker.address, SENT[0]);
    assert!(broker.end(Signal::SIGTERM).success());
    let mut broker = Broker::start(&directory.0, "second", mode);
    for message in &SENT[1..] {
        publish(broker.address, message);
    }
    broker.end(signal);
    directory
}

/// The start that follows, in each of the other modes, then one in the first
/// mode again: each finds the messages of `kept`, once.
fn every_other_mode_finds(mode: &[&str], signal: Signal, kept: &[&str]) {
    for other in MODES.into_iter().filter(|other| *other != mode) {
        let directory = left_by(mode, signal);
        for (label, next) in [("other", other), ("back", mode)] {
            let mut broker = Broker::start(&directory.0, label, next);
            assert_eq!(
                waiting(broker.address),
                kept,
                "{mode:?}, {signal}, {next:?}"
            );
            assert!(broker.end(Signal::SIGTERM).success());
        }
    }
}

#[test]
fn a_store_that_the_log_mode_left_is_whole_in_the_other_modes() {
    every_other_mode_finds(LOG, Signal::SIGKILL, &SENT);
    every_other_mode_finds(LOG, Signal::SIGTERM, &SENT);
}

#[test]
fn a_store_that_the_durable_mode_left_is_whole_in_the_other_modes() {
    every_other_mode_finds(DURABLE, Signal::SIGKILL, &SENT);
    every_other_mode_finds(DURABLE, Signal::SIGTERM, &SENT);
}

/// A kill leaves the last snapshot, whatever the mode of the next start.
#[test]
fn a_store_that_the_volatile_mode_left_is_its_last_snapshot_in_the_other_modes() {
    every_other_mode_finds(SNAPSHOT_AT_STOP, Signal::SIGKILL, &SENT[..1]);
    every_other_mode_finds(SNAPSHOT_AT_STOP, Signal::SIGTERM, &SENT);
}

/// A log that the `log` mode refuses is refused in every mode with the same
/// words, and kept: damaged before its end, of another store, or alone.
#[test]
fn a_log_that_is_refused_is_refused_in_every_mode_and_kept() {
    let directory = left_by(LOG, Signal::SIGKILL);
    let store = directory.0.join("store.sqlite");
    let log = directory.0.join("store.sqlite.mlog");
    let whole = std::fs::read(&log).unwrap();
    let mut damaged = whole.clone();
    damaged[60] ^= 1;
    let foreign = std::fs::read(left_by(LOG, Signal::SIGKILL).0.join("store.sqlite.mlog")).unwrap();
    for (case, bytes) in [
        ("damaged", &damaged),
        ("foreign", &foreign),
        ("alone", &whole),
    ] {
        std::fs::write(&log, bytes).unwrap();
        if case == "alone" {
            std::fs::remove_file(&store).unwrap();
        }
        let refused = MODES.map(|mode| {
            let label = format!("{case}-{}", mode[1]);
            let refused = Broker::try_start(&directory.0, &label, mode).err();
            let (status, text) = refused.unwrap_or_else(|| panic!("{label} starts"));
            assert_eq!(status, Some(2), "{label}: {text}");
            assert!(std::fs::read(&log).unwrap() == *bytes, "{label}: kept");
            let line = text.lines().find(|line| line.contains("refused"));
            line.unwrap_or_else(|| panic!("{label}: {text}")).to_owned()
        });
        assert_eq!(refused[1], refused[0], "{case}");
        assert_eq!(refused[2], refused[0], "{case}");
    }
}

/// `mqttiumd policy` works on the image alone: it refuses a store whose log
/// holds more, and not the one of a clean stop.
#[test]
fn a_change_of_policy_is_refused_while_the_log_holds_more_than_the_image() {
    for (signal, code) in [
        (Signal::SIGKILL, "store_log_not_in_image"),
        (Signal::SIGTERM, "invalid_old_policy"),
    ] {
        let directory = left_by(LOG, signal);
        let of = |name: &str| {
            directory
                .0
                .join(name)
                .into_os_string()
                .into_string()
                .unwrap()
        };
        let (none, store) = (of("none.json"), of("store.sqlite"));
        for (action, last) in [
            ("plan", ["--out".to_owned(), of("plan.json")].to_vec()),
            (
                "apply",
                [
                    "--plan".into(),
                    none.clone(),
                    "--backup".into(),
                    of("backup.sqlite"),
                ]
                .to_vec(),
            ),
        ] {
            let output = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
                .args(["policy", action, "--db", &store])
                .args(["--old-identities", &none, "--new-identities", &none])
                .args(last)
                .output()
                .unwrap();
            let answer: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(answer["code"], code, "{action}: {answer}");
            assert_eq!(output.status.code(), Some(2), "{action}");
        }
    }
}
