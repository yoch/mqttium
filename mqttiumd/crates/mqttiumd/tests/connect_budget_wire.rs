//! The CONNECT budget decided at the start of the turn, read on the wire.
//!
//! A real executable over loopback TCP, built with the feature
//! `test-hooks`, so the production clock and turn order run. The answer
//! of a taken CONNECT's open is made ready while the broker does not
//! turn, and the broker turns again only once that CONNECT's budget has
//! ended: its first overdue turn then holds the answer before it reads
//! the store's results. The budget decides first (the open was submitted,
//! so the connection closes without CONNACK, `connect_deadline`); a
//! success answer is never sent.
//!
//! Hooks (`--test-control DIR`): `hold-lifecycle-persist` holds the store
//! worker before a persisted lifecycle request, here the open
//! (`held-lifecycle-persist` marks it);
//! `hold-pass` parks the broker before the clock reading of its next pass
//! (`held-pass` marks it).
#![cfg(all(target_os = "linux", feature = "test-hooks"))]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// `mqttiumd_connect_timeout`, its smallest value.
const BUDGET: Duration = Duration::from_secs(1);

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-connect-budget-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\nmqttiumd_connect_timeout {}\n",
                BUDGET.as_secs()
            ),
        )
        .unwrap();
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(extra.split_whitespace());
        }
        command.args([
            "-c",
            conf.to_str().unwrap(),
            "--db",
            dir.join("store.sqlite").to_str().unwrap(),
            "--events",
            dir.join("events.jsonl").to_str().unwrap(),
            "--event-level",
            "audit",
            "--test-control",
            dir.to_str().unwrap(),
        ]);
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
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

    fn events(&self) -> String {
        std::fs::read_to_string(self.dir.join("events.jsonl")).unwrap_or_default()
    }

    /// The event lines holding every one of `parts`.
    fn count(&self, parts: &[&str]) -> usize {
        self.events()
            .lines()
            .filter(|line| parts.iter().all(|part| line.contains(part)))
            .count()
    }

    fn wait_for(&self, what: &str, done: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(
                Instant::now() < end,
                "{what} not seen within 10 s; events:\n{}",
                self.events()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn exists(path: &Path) -> bool {
    path.exists()
}

/// An MQTT 5 CONNECT, clean start, Keep Alive 60, no properties.
fn connect_v5(client_id: &str) -> Vec<u8> {
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x02, 0, 60, 0];
    body.extend_from_slice(&u16::try_from(client_id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(client_id.as_bytes());
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    packet
}

/// Everything the broker writes until it closes (10 s at most).
fn read_to_close(stream: &mut TcpStream) -> Vec<u8> {
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let end = Instant::now() + Duration::from_secs(10);
    let mut out = Vec::new();
    let mut buf = [0u8; 256];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => return out,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                assert!(
                    Instant::now() < end,
                    "the connection is still open 10 s after its budget; read {out:02x?}"
                );
            }
            Err(e) if e.kind() == ErrorKind::ConnectionReset => return out,
            Err(e) => panic!("read: {e}"),
        }
    }
}

/// A CONNECT whose open answer is ready, unread, when its budget ends is
/// closed by the budget at the start of that turn, before the answer is
/// read: no CONNACK leaves, one `connect_deadline` close is recorded.
#[test]
fn an_open_answer_ready_at_the_first_overdue_turn_never_reaches_the_client() {
    let broker = Broker::start();
    let hold_store = broker.file("hold-lifecycle-persist");
    let held_store = broker.file("held-lifecycle-persist");
    let hold_pass = broker.file("hold-pass");
    let held_pass = broker.file("held-pass");
    std::fs::write(&hold_store, b"").unwrap();

    let mut client = TcpStream::connect(broker.addr).expect("connect");
    client.set_nodelay(true).unwrap();
    client.write_all(&connect_v5("budget-witness")).unwrap();
    // The CONNECT is taken and its open submitted; the store worker holds
    // the open before serving it.
    broker.wait_for("the open held", || exists(&held_store));
    assert_eq!(
        broker.count(&["\"command_submitted\"", "SessionLifecycle", "\"Open\""]),
        1,
        "conformance-guard: the held request is the CONNECT's open"
    );
    let taken = Instant::now();
    // The broker parks before its next clock reading; then the open is
    // served and its answer queues while the broker does not turn.
    std::fs::write(&hold_pass, b"").unwrap();
    broker.wait_for("the broker parked", || exists(&held_pass));
    std::fs::remove_file(&hold_store).unwrap();
    broker.wait_for("the store worker let go", || !exists(&held_store));
    broker.wait_for("the open answered", || {
        broker.count(&["\"store_result\"", "SessionOpen", "Committed"]) == 1
    });
    // The answer is written once the worker serves the group: the budget,
    // counted from the take, ends while the broker stays parked.
    let overdue = taken + BUDGET + Duration::from_millis(500);
    std::thread::sleep(overdue.saturating_duration_since(Instant::now()));
    assert!(
        exists(&held_pass),
        "conformance-guard: the broker stayed parked until the budget ended"
    );
    for (name, stream) in [("first", &client)] {
        stream.set_nonblocking(true).unwrap();
        let mut peek = [0u8; 64];
        let read = stream.peek(&mut peek);
        assert!(
            matches!(&read, Err(e) if e.kind() == ErrorKind::WouldBlock),
            "conformance-guard: nothing was written to the {name} client before the overdue \
             turn: {read:?} {:02x?}",
            &peek[..*read.as_ref().unwrap_or(&0)]
        );
        stream.set_nonblocking(false).unwrap();
    }
    std::fs::remove_file(&hold_pass).unwrap();

    let bytes = read_to_close(&mut client);
    assert!(
        bytes.first() != Some(&0x20),
        "conformance-assert: a CONNACK left for a CONNECT past its budget: {bytes:02x?}"
    );
    broker.wait_for("the connect_deadline close", || {
        broker.count(&["\"connection_closed\"", "connect_deadline"]) == 1
    });
}
