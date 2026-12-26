//! A process short of file descriptors, against the real executable: the
//! limit is set on the broker's process alone.
//!
//! - A soft limit below what the connections need is raised at the start.
//! - A hard limit below it is said (`startup_warning`), and the broker
//!   serves the connections it leaves room for: with all of them taken, a
//!   rotation of the journal, a snapshot, a reload and the stop still open
//!   their files, and a client that leaves makes room for another.
//! - An `accept` without a descriptor left is tried again: a client that
//!   waited is served once another has left, and the record of it is not
//!   repeated at each attempt.
//! - The kernel's table of descriptors has the size of the run before the
//!   first client comes.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;
use serde_json::Value;

const PATIENCE: Duration = Duration::from_secs(20);
/// The connections of a build with `test-hooks`, the default otherwise.
const CONFIGURED: usize = if cfg!(feature = "test-hooks") {
    16
} else {
    4_096
};

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    /// Starts the broker on `body` in `dir`, journalling to `events.jsonl`,
    /// after the shell command `limit`.
    fn start(dir: &Path, limit: &str, body: &str) -> Self {
        std::fs::write(
            dir.join("mosquitto.conf"),
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\nlog_dest file events.jsonl\n{body}"
            ),
        )
        .unwrap();
        let mut child = Command::new("sh")
            .current_dir(dir)
            .args(["-c", &format!("{limit}; exec \"$0\" -c mosquitto.conf")])
            .arg(env!("CARGO_BIN_EXE_mqttiumd"))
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

    /// The records of `kind` in the journal and its rotated segment.
    fn records(&self, kind: &str) -> Vec<Value> {
        ["events.jsonl.previous", "events.jsonl"]
            .iter()
            .flat_map(|name| {
                journal::journal_file_text(self.dir.join(name))
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .filter(|record| record["kind"] == kind)
            .collect()
    }

    /// The first record of `kind`, once written by a run still serving.
    fn wait_for(&mut self, kind: &str) -> Value {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(record) = self.records(kind).into_iter().next() {
                return record;
            }
            let ended = self.child.try_wait().unwrap();
            assert!(ended.is_none(), "the run ended before {kind}: {ended:?}");
            assert!(Instant::now() < deadline, "no {kind}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn proc(&self, name: &str) -> PathBuf {
        PathBuf::from(format!("/proc/{}/{name}", self.child.id()))
    }

    /// The numbers of the open descriptors.
    fn descriptors(&self) -> Vec<u64> {
        std::fs::read_dir(self.proc("fd"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .map(|number| number.parse().unwrap())
            .collect()
    }

    /// The lowest number no open descriptor has. Higher ones may be open:
    /// a process may inherit any number.
    fn lowest_free_descriptor(&self) -> u64 {
        let open = self.descriptors();
        (0..).find(|number| !open.contains(number)).unwrap()
    }

    /// The descriptors the kernel's table of the process has room for.
    fn table_size(&self) -> usize {
        std::fs::read_to_string(self.proc("status"))
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("FDSize:"))
            .and_then(|size| size.trim().parse().ok())
            .unwrap()
    }

    /// The soft limit of open files in force on the process.
    fn soft_limit(&self) -> usize {
        std::fs::read_to_string(self.proc("limits"))
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("Max open files"))
            .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
            .unwrap()
    }

    /// The processor time the process has used, in clock ticks.
    fn ticks(&self) -> u64 {
        let stat = std::fs::read_to_string(self.proc("stat")).unwrap();
        let after_name = stat.rsplit(") ").next().unwrap();
        let fields: Vec<&str> = after_name.split(' ').collect();
        // utime and stime, the 14th and 15th fields of proc_pid_stat(5).
        fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap()
    }

    fn stop(mut self) {
        self.signal(Signal::SIGTERM);
        assert!(self.child.wait().unwrap().success(), "not a clean stop");
        assert_eq!(self.records("stopped").len(), 1);
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-descriptors-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Sends an MQTT 3.1.1 CONNECT, without waiting for its answer.
fn offer(addr: SocketAddr, id: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    let length = u8::try_from(id.len()).unwrap();
    let mut packet = vec![
        0x10,
        12 + length,
        0,
        4,
        b'M',
        b'Q',
        b'T',
        b'T',
        4,
        2,
        0,
        0,
        0,
        length,
    ];
    packet.extend_from_slice(id.as_bytes());
    // A broker that refused the connection may have closed it already.
    let _ = stream.write_all(&packet);
    stream
}

/// Whether the broker accepts the connection within `patience`: `None`
/// when it neither accepts nor closes it.
fn accepted(stream: &mut TcpStream, patience: Duration) -> Option<bool> {
    stream.set_read_timeout(Some(patience)).unwrap();
    let mut connack = [0; 4];
    match stream.read_exact(&mut connack) {
        Ok(()) => Some(connack == [0x20, 2, 0, 0]),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
            ) =>
        {
            None
        }
        Err(_) => Some(false),
    }
}

fn connect(addr: SocketAddr, id: &str) -> TcpStream {
    let mut stream = offer(addr, id);
    assert_eq!(accepted(&mut stream, PATIENCE), Some(true), "{id}");
    stream
}

/// PINGREQ and its answer: the connection is served.
fn ping(stream: &mut TcpStream) {
    stream.write_all(&[0xc0, 0]).unwrap();
    let mut answer = [0; 2];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [0xd0, 0]);
}

/// A client served once the broker has room: the close of the one that
/// left may still be on its way.
fn connect_when_room(addr: SocketAddr, id: &str) -> TcpStream {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let mut stream = offer(addr, id);
        if accepted(&mut stream, PATIENCE) == Some(true) {
            return stream;
        }
        assert!(Instant::now() < deadline, "no room for {id}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The hard limit of open files the broker inherits.
fn hard_limit() -> usize {
    let limit = Command::new("sh").args(["-c", "ulimit -H -n"]).output();
    let limit = String::from_utf8(limit.unwrap().stdout).unwrap();
    limit.trim().parse().unwrap_or(usize::MAX)
}

/// A soft limit of 6 descriptors, too few for the start, and a hard
/// limit that leaves room for every connection: the soft one is raised,
/// nothing is said, and the clients are served.
#[test]
fn a_low_soft_limit_is_raised_for_the_configured_connections() {
    let dir = temp_dir("soft");
    // Without a hard limit high enough there is nothing to raise.
    if hard_limit() < CONFIGURED + 41 {
        return;
    }
    let mut broker = Broker::start(&dir, "ulimit -S -n 6", "persistence false\n");
    assert!(
        broker.soft_limit() >= CONFIGURED + 20,
        "{}",
        broker.soft_limit()
    );
    let ready = broker.wait_for("ready");
    assert_eq!(ready["details"]["max_connections"], CONFIGURED);
    assert!(broker.records("startup_warning").is_empty());
    let mut clients: Vec<_> = (0..16)
        .map(|n| connect(broker.addr, &format!("c{n}")))
        .collect();
    clients.iter_mut().for_each(ping);
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The table does not double, and make the acceptor wait, while the clients
/// come: it has room for all of them at the start. What was opened for that
/// is closed: the clients have the lowest numbers.
#[test]
fn the_table_of_descriptors_has_its_size_before_the_clients() {
    if hard_limit() < 1_000 + 41 {
        return;
    }
    let dir = temp_dir("table");
    let broker = Broker::start(&dir, ":", "max_connections 1000\npersistence false\n");
    let size = broker.table_size();
    assert!(size >= 1_000 + 41, "{size}");
    let _clients: Vec<_> = (0..16)
        .map(|n| connect(broker.addr, &format!("c{n}")))
        .collect();
    let open = broker.descriptors();
    assert!(open.iter().all(|number| *number < 1_000), "{open:?}");
    assert_eq!(broker.table_size(), size);
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A hard limit of 48 descriptors, below what any build's connections
/// need.
#[test]
fn a_low_hard_limit_bounds_the_connections_and_keeps_the_files_open() {
    let dir = temp_dir("hard");
    let body = format!(
        "global_max_connections 100\npersistence true\npersistence_location {}/\nmqttiumd_storage_mode volatile\nmqttiumd_snapshot_interval 1\nmqttiumd_event_level audit\nmqttiumd_events_max_bytes 1048576\n",
        dir.display()
    );
    let mut broker = Broker::start(&dir, "ulimit -n 48", &body);
    let warning = &broker.wait_for("startup_warning")["details"]["warning"];
    let ready = &broker.wait_for("ready")["details"];
    let room = usize::try_from(ready["max_connections"].as_u64().unwrap()).unwrap();
    assert!((1..16).contains(&room), "{room}");
    // The other limits are those of as many connections.
    assert_eq!(ready["commands_in_flight"], 16, "{ready}");
    let said = warning.as_str().unwrap();
    assert!(
        said.contains("limit of 48 open files")
            && said.contains(&format!("room for {room} connections"))
            && said.contains("LimitNOFILE="),
        "{said}"
    );
    let mut clients: Vec<_> = (0..room)
        .map(|n| connect(broker.addr, &format!("c{n}")))
        .collect();
    // More clients than descriptors, one after the other: each is closed.
    for n in 0..48 {
        let mut refused = offer(broker.addr, &format!("r{n}"));
        assert_eq!(accepted(&mut refused, PATIENCE), Some(false));
    }
    // With every connection taken: the journal's next segment, a snapshot
    // of a store that changed, and the configuration file read again.
    let mut retained = vec![0x31, 3, 0, 1, b't'];
    retained.extend_from_slice(&[0x30, 3, 0, 1, b't'].repeat(400));
    while broker.records("log_rotated").is_empty() {
        clients[0].write_all(&retained).unwrap();
        ping(&mut clients[0]);
        assert!(broker.child.try_wait().unwrap().is_none(), "the run ended");
    }
    broker.wait_for("volatile_snapshot_saved");
    broker.signal(Signal::SIGHUP);
    broker.wait_for("policy_reload_completed");
    assert!(broker.records("volatile_snapshot_failed").is_empty());
    clients.iter_mut().for_each(ping);
    drop(clients.pop());
    clients.push(connect_when_room(broker.addr, "next"));
    clients.iter_mut().for_each(ping);
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Where nothing gives the number of the connections, that of the open files
/// is no warning: the start says how many it serves, and why.
#[test]
fn a_low_hard_limit_is_no_warning_without_a_number() {
    let dir = temp_dir("unset");
    let mut broker = Broker::start(&dir, "ulimit -n 48", "persistence false\n");
    let ready = &broker.wait_for("ready")["details"];
    assert_eq!(ready["max_connections_bound"], "open files", "{ready}");
    assert!((1..16).contains(&ready["max_connections"].as_u64().unwrap()));
    assert!(broker.records("startup_warning").is_empty());
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The limit lowered on the running process to the number its acceptor holds
/// for the next connection: no lower one is free.
#[test]
fn an_accept_without_a_descriptor_waits_for_one() {
    let dir = temp_dir("accept");
    let broker = Broker::start(&dir, ":", "persistence false\n");
    let _first = connect(broker.addr, "first");
    // The acceptor waits with the lowest number free reserved.
    std::thread::sleep(Duration::from_millis(100));
    let limit = broker.lowest_free_descriptor() + 1;
    let pid = broker.child.id().to_string();
    let set = Command::new("prlimit")
        .args(["--pid", &pid, &format!("--nofile={limit}:")])
        .status()
        .expect("prlimit (util-linux)");
    assert!(set.success());
    // One client takes the last number; one the broker closed meanwhile
    // takes another client.
    let mut served = Vec::new();
    let stalled = loop {
        assert!(served.len() < 8, "no accept_stalled at the limit {limit}");
        served.push(connect(broker.addr, &format!("c{}", served.len())));
        std::thread::sleep(Duration::from_millis(300));
        if let Some(stalled) = broker.records("accept_stalled").into_iter().next() {
            break stalled;
        }
    };
    assert_eq!(stalled["details"]["cause"], "EMFILE", "{stalled}");
    assert_eq!(stalled["details"]["failures"], 1);
    assert_eq!(stalled["details"]["listener"], broker.addr.to_string());
    // A client waits, unanswered; the others are served; the acceptor
    // neither spins nor repeats its record.
    let mut waiting = offer(broker.addr, "waiting");
    let before = broker.ticks();
    assert_eq!(accepted(&mut waiting, Duration::from_millis(1_500)), None);
    let used = broker.ticks() - before;
    assert!(used < 75, "{used} ticks of 150 while nothing happened");
    served.iter_mut().for_each(ping);
    assert_eq!(broker.records("accept_stalled").len(), 1);
    drop(served.pop());
    assert_eq!(accepted(&mut waiting, PATIENCE), Some(true));
    ping(&mut waiting);
    broker.stop();
    std::fs::remove_dir_all(&dir).unwrap();
}
