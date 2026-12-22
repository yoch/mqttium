//! The text of a client, a file or a configuration line in the journal's
//! records, against the real executable: a record too long for its line is
//! written shortened and says so (`details.shortened`), and the run goes
//! on.
//!
//! - a ClientID of quotes, each two bytes in a record;
//! - at start-up, a warning, a Mosquitto database and a store file under a
//!   path of control characters, each six bytes in a record;
//! - at a reload, a password file that does not exist under a long name,
//!   and an included file that is not UTF-8 under a long path.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// Starts the broker on `body` in `dir`, journalling to `events.jsonl`.
    fn start(dir: &Path, body: &str) -> Self {
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest file events.jsonl\n{body}"
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .current_dir(dir)
            .args(["-c", "mosquitto.conf"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|addr| addr.parse().ok());
        let Some(addr) = addr else {
            panic!("not ready ({:?}): {line:?}", child.wait());
        };
        Self {
            child,
            addr,
            dir: dir.to_owned(),
        }
    }

    fn signal(&self, signal: Signal) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.child.id()).unwrap());
        nix::sys::signal::kill(pid, signal).unwrap();
    }

    /// The `n`th record of `kind`, once written by a run still serving.
    fn record(&mut self, kind: &str, n: usize) -> serde_json::Value {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let text = journal::journal_file_text(self.dir.join("events.jsonl"));
            let found = text
                .lines()
                .map(|line| {
                    // The budget of a line and the `time` member's 37 bytes.
                    assert!(line.len() < 2_048 + 37, "a line of {} bytes", line.len());
                    serde_json::from_str::<serde_json::Value>(line).unwrap()
                })
                .filter(|record| record["kind"] == kind)
                .nth(n - 1);
            if let Some(record) = found {
                return record;
            }
            let ended = self.child.try_wait().unwrap();
            assert!(
                ended.is_none(),
                "the run ended before {kind} #{n}: {ended:?}"
            );
            assert!(Instant::now() < deadline, "no {kind} #{n}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn stop(mut self) {
        self.signal(Signal::SIGTERM);
        assert!(self.child.wait().unwrap().success(), "not a clean stop");
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("mqttiumd-event-text-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A directory of `dir` whose path takes over 2,400 bytes in a record: two
/// names of 200 control characters.
fn long_directory(dir: &Path) -> PathBuf {
    let long = dir.join("\u{1}".repeat(200)).join("\u{2}".repeat(200));
    std::fs::create_dir_all(&long).unwrap();
    long
}

fn field(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Sends a packet and reads the answer: its first byte and its body.
fn exchange(stream: &mut TcpStream, first: u8, body: &[u8]) -> (u8, Vec<u8>) {
    let mut out = vec![first];
    let mut length = body.len();
    loop {
        let more = if length > 127 { 0x80 } else { 0 };
        out.push((length % 128) as u8 | more);
        length /= 128;
        if more == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    stream.write_all(&out).unwrap();
    let mut head = [0; 2];
    stream.read_exact(&mut head).expect("an answer");
    assert!(head[1] < 128, "a short answer");
    let mut answer = vec![0; usize::from(head[1])];
    stream.read_exact(&mut answer).unwrap();
    (head[0], answer)
}

/// An MQTT 3.1.1 connection, its session kept unless `clean`.
fn connect(addr: SocketAddr, id: &[u8], clean: bool) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[4, if clean { 2 } else { 0 }, 0, 60]);
    field(id, &mut body);
    let (first, connack) = exchange(&mut stream, 0x10, &body);
    assert_eq!((first, connack[1]), (0x20, 0), "CONNACK");
    stream
}

/// A session of a long ClientID misses a message its bound refuses: the
/// record that counts it is written, the ClientID cut and named, the
/// session's own number beside it, and the broker keeps serving.
#[test]
fn a_long_client_id_in_a_queue_record_does_not_end_the_run() {
    let dir = temp_dir("client");
    let mut broker = Broker::start(&dir, "persistence false\nmax_queued_messages 1\n");
    let id = "\"".repeat(950);
    let mut subscriber = connect(broker.addr, id.as_bytes(), false);
    let mut body = vec![0, 1];
    field(b"t", &mut body);
    body.push(1);
    assert_eq!(
        exchange(&mut subscriber, 0x82, &body),
        (0x90, vec![0, 1, 1])
    );
    subscriber.write_all(&[0xe0, 0]).unwrap();
    assert_eq!(subscriber.read(&mut [0; 1]).unwrap_or(0), 0);
    let mut publisher = connect(broker.addr, b"pub", true);
    let mut publish = |packet: u8| {
        let mut body = Vec::new();
        field(b"t", &mut body);
        body.extend_from_slice(&[0, packet, b'm']);
        exchange(&mut publisher, 0x32, &body)
    };
    for packet in 1..=3 {
        assert_eq!(publish(packet), (0x40, vec![0, packet]), "PUBACK");
    }
    let record = broker.record("session_queue_dropped", 1);
    assert_eq!(record["details"]["shortened"], "client_id", "{record}");
    let kept = record["client_id"].as_str().unwrap();
    assert!(id.starts_with(kept) && kept.len() > 900, "{record}");
    assert!(record["session"].as_str().unwrap().parse::<u64>().is_ok());
    assert_eq!(publish(4), (0x40, vec![0, 4]), "still serving");
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The start-up records that carry a path are written whatever its length:
/// the broker starts, and each names what it cut.
#[test]
fn long_paths_in_the_startup_records_do_not_refuse_the_start() {
    let dir = temp_dir("startup");
    let long = long_directory(&dir);
    std::fs::write(long.join("mosquitto.db"), b"another broker's database").unwrap();
    let passwords = long.join("passwords");
    std::fs::write(&passwords, b"").unwrap();
    std::fs::set_permissions(&passwords, std::fs::Permissions::from_mode(0o644)).unwrap();
    let body = format!(
        "persistence true\npersistence_location {}/\npassword_file {}\n",
        long.display(),
        passwords.display()
    );
    let shortened = |broker: &mut Broker, kind: &str, member: &str, whole: &str| {
        let record = broker.record(kind, 1);
        assert_eq!(record["details"]["shortened"], member, "{record}");
        let kept = record["details"][member].as_str().unwrap();
        assert!(whole.contains(kept) && kept.len() > 200, "{record}");
    };
    let long = long.display().to_string();
    let mut broker = Broker::start(&dir, &body);
    shortened(&mut broker, "mosquitto_db_found", "path", &long);
    let warning = broker.record("startup_warning", 1);
    assert_eq!(warning["details"]["shortened"], "warning", "{warning}");
    broker.stop();
    // A store file others may read is made private, and said to be.
    let store = Path::new(&long).join("mqttiumd.sqlite");
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o644)).unwrap();
    let mut broker = Broker::start(&dir, &body);
    shortened(&mut broker, "store_file_mode_tightened", "path", &long);
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A reload of a file that names a missing password file, or includes one
/// that is not UTF-8, under a long path: the refusal is written, its text
/// cut and named, and the configuration in force stays.
#[test]
fn a_reload_refused_with_a_long_text_does_not_end_the_run() {
    let dir = temp_dir("reload");
    let mut broker = Broker::start(&dir, "persistence false\n");
    let conf = dir.join("mosquitto.conf");
    let started = std::fs::read_to_string(&conf).unwrap();
    let included = long_directory(&dir);
    std::fs::write(included.join("broken.conf"), [0xff, 0xfe, b'\n']).unwrap();
    for (n, (line, text)) in [
        (format!("password_file {}", "a".repeat(1_900)), "aaaa"),
        (format!("include_dir {}", included.display()), "\u{1}\u{1}"),
    ]
    .iter()
    .enumerate()
    {
        std::fs::write(&conf, format!("{started}{line}\n")).unwrap();
        broker.signal(Signal::SIGHUP);
        let record = broker.record("policy_reload_failed", n + 1);
        assert_eq!(record["details"]["shortened"], "first", "{record}");
        assert!(record["details"]["first"].as_str().unwrap().contains(text));
        drop(connect(broker.addr, b"after", true));
    }
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
