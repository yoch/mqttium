//! A broker that stalls is not the peer's slowness: bytes that arrived in
//! time and are read late, after the broker's own stall, are judged as
//! they arrived. Each test stops the whole broker (`SIGSTOP`) while the
//! peer completes what it was sending, continues it past the bound, and
//! reads the answer, in both serving modes (reactor threads, and the
//! single owner).
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [&["--io-threads", "2"], &["--io-threads", "0"]];

/// Longer than the time of a packet in progress, 5 s in these tests.
const STALL: Duration = Duration::from_secs(6);

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(mode: &[&str]) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-stalled-reader-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let conf = dir.join("mosquitto.conf");
        let settings = "allow_anonymous true\nmqttiumd_partial_packet_timeout 5\n";
        std::fs::write(&conf, settings).expect("configuration");
        let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args(mode).args([
            "-c",
            conf.to_str().unwrap(),
            "--storage-mode",
            "volatile",
            "--listen",
            "127.0.0.1:0",
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
        ]);
        let stderr = std::fs::File::create(dir.join("stderr.log")).expect("stderr file");
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        Self { child, addr, dir }
    }

    /// Stops the whole process (`SIGSTOP`) or continues it (`SIGCONT`).
    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .expect("kill");
        assert!(status.success(), "kill {name}");
    }

    /// Waits until every thread of the broker is stopped (state `T` in
    /// `/proc/<pid>/task/<tid>/stat`). `kill` returns once the stop is
    /// sent; the threads stop only once one of them runs to take it, and
    /// on a loaded machine the others go on meanwhile, for milliseconds:
    /// a PINGREQ written then is heard before the stall, and a correct
    /// broker closes the connection after it, the peer silent for the
    /// whole stall.
    fn wait_stopped(&self) {
        let tasks = format!("/proc/{}/task", self.child.id());
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let all = std::fs::read_dir(&tasks).expect("task list").all(|task| {
                let stat = std::fs::read_to_string(task.expect("task").path().join("stat"))
                    .unwrap_or_default();
                // `tid (name) state …`; the name may hold spaces and parentheses.
                stat.rsplit_once(") ")
                    .is_some_and(|(_, rest)| rest.starts_with('T'))
            });
            if all {
                return;
            }
            assert!(Instant::now() < deadline, "the broker did not stop");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Runs `during` with the broker stopped for `STALL`, from the instant
    /// every one of its threads is stopped. Returns that instant and when
    /// the continue was sent.
    fn stalled(&self, during: impl FnOnce()) -> (Instant, Instant) {
        self.signal("-STOP");
        self.wait_stopped();
        let stopped = Instant::now();
        during();
        thread::sleep(STALL);
        self.signal("-CONT");
        (stopped, Instant::now())
    }

    /// What tells the causes of a failure apart: whether the process has
    /// ended (its exit status), the close codes journalled, read only once
    /// the process is known alive and after a grace for a record written
    /// just after its socket was shut (a slow disk can hold that write for
    /// seconds), and the broker's standard error. The directory is kept
    /// for inspection.
    fn diagnosis(&mut self) -> String {
        let status = self.child.try_wait();
        let mut closes = self.closed();
        if matches!(status, Ok(None)) {
            let grace = Instant::now() + Duration::from_secs(10);
            while closes.is_empty() && Instant::now() < grace {
                thread::sleep(Duration::from_millis(10));
                closes = self.closed();
            }
        }
        let stderr = std::fs::read_to_string(self.dir.join("stderr.log")).unwrap_or_default();
        format!(
            "exit status {status:?} (None: running), closes {closes:?}, journal kept in {}, standard error:\n{stderr}",
            self.dir.display()
        )
    }

    /// The close codes recorded so far, in order.
    fn closed(&self) -> Vec<String> {
        journal::journal_file_text(self.dir.join("events.jsonl"))
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == "connection_closed")
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.signal_quietly();
        let _ = self.child.kill();
        let _ = self.child.wait();
        if !thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

impl Broker {
    fn signal_quietly(&self) -> std::io::Result<std::process::ExitStatus> {
        Command::new("kill")
            .args(["-CONT", &self.child.id().to_string()])
            .stderr(Stdio::null())
            .status()
    }
}

/// The broker under test. `MQTTIUMD_TEST_BROKER_ARGS` (whitespace-separated)
/// is put first on its command line.
fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut length = body.len();
    loop {
        let mut byte = (length % 128) as u8;
        length /= 128;
        if length > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if length == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn text(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value);
}

/// An MQTT 5 CONNECT with Clean Start and Keep Alive `keep_alive`.
fn connect(id: &[u8], keep_alive: u16) -> Vec<u8> {
    let mut body = Vec::new();
    text(b"MQTT", &mut body);
    body.extend_from_slice(&[5, 0x02]);
    body.extend_from_slice(&keep_alive.to_be_bytes());
    body.push(0);
    text(id, &mut body);
    packet(0x10, &body)
}

fn read_packet(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let mut length = 0usize;
    let mut shift = 0;
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte)?;
        length |= usize::from(byte[0] & 0x7f) << shift;
        shift += 7;
        if byte[0] & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body)?;
    Ok((first[0], body))
}

fn client(broker: &Broker) -> TcpStream {
    let stream = TcpStream::connect(broker.addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
}

/// A QoS 1 PUBLISH whose second part arrives while the broker is stopped,
/// read only after the partial-packet bound has passed, is acknowledged:
/// the peer completed it in time.
#[test]
fn a_split_publish_completed_during_a_broker_stall_is_acknowledged() {
    for mode in MODES {
        for split in [1usize, 2, 5, 12] {
            let broker = Broker::start(mode);
            let mut stream = client(&broker);
            stream.write_all(&connect(b"split", 30)).unwrap();
            let (first, body) = read_packet(&mut stream).unwrap();
            assert!(first == 0x20 && body[1] == 0, "{mode:?}: CONNACK");
            let mut body = Vec::new();
            text(b"t", &mut body);
            body.extend_from_slice(&[0, 7, 0]);
            body.extend_from_slice(b"payload");
            let publish = packet(0x32, &body);
            stream.write_all(&publish[..split]).unwrap();
            // The first part is read before the stall.
            thread::sleep(Duration::from_millis(300));
            broker.stalled(|| stream.write_all(&publish[split..]).unwrap());
            let answer = read_packet(&mut stream);
            assert!(
                matches!(&answer, Ok((0x40, body)) if body[..2] == [0, 7]),
                "{mode:?} split {split}: {answer:?}, closes {:?}",
                broker.closed()
            );
        }
    }
}

/// A PINGREQ sent in time, while the broker is stopped past one and a half
/// Keep Alive, is answered: the peer was not silent.
#[test]
fn a_pingreq_sent_during_a_broker_stall_is_answered() {
    for mode in MODES {
        let mut broker = Broker::start(mode);
        let mut stream = client(&broker);
        stream.write_all(&connect(b"late-ping", 1)).unwrap();
        let (first, body) = read_packet(&mut stream).unwrap();
        let connack = Instant::now();
        assert!(first == 0x20 && body[1] == 0, "{mode:?}: CONNACK");
        let (stopped, continued) = broker.stalled(|| stream.write_all(&[0xc0, 0]).unwrap());
        let answer = read_packet(&mut stream);
        let answered = Instant::now();
        if !matches!(&answer, Ok((0xd0, _))) {
            panic!(
                "{mode:?}: {answer:?}; stopped {:?} after the CONNACK (Keep Alive bound 1.5 s), \
                 stalled {:?}, answer read {:?} after the continue; {}",
                stopped - connack,
                continued - stopped,
                answered - continued,
                broker.diagnosis()
            );
        }
    }
}

/// A CONNECT sent in time, while the broker is stopped past the CONNECT
/// deadline (3 s), is answered: the peer's CONNECT arrived in time, and the
/// session open has its own budget from the instant the broker takes it.
#[test]
fn a_connect_sent_during_a_broker_stall_is_answered() {
    for mode in MODES {
        let mut broker = Broker::start(mode);
        let mut stream = client(&broker);
        // The connection is accepted before the stall.
        thread::sleep(Duration::from_millis(300));
        let (stopped, continued) =
            broker.stalled(|| stream.write_all(&connect(b"late-connect", 30)).unwrap());
        let answer = read_packet(&mut stream);
        let answered = Instant::now();
        if !matches!(&answer, Ok((0x20, body)) if body[1] == 0) {
            panic!(
                "{mode:?}: {answer:?}; stalled {:?} (CONNECT deadline 3 s), answer read {:?} \
                 after the continue; {}",
                continued - stopped,
                answered - continued,
                broker.diagnosis()
            );
        }
    }
}
