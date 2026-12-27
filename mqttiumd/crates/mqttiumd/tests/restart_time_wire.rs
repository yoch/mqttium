//! What the time the broker is stopped does to a duration a client asked
//! for: the Session Expiry Interval of a detached session (MQTT 5,
//! 3.1.2.11.2 and 4.1) and the Message Expiry Interval of a stored or
//! retained publication (3.3.2.3.3).
//!
//! The real executable on the clocks of the machine, stopped cleanly and
//! started again on the same store. Each scenario is played in every storage
//! mode, the volatile one with the snapshot that a clean stop writes, and
//! twice: on the same boot-time clock, whose origin has to be recognised from
//! one process to the next, and in a time namespace where that clock has
//! another origin, as after a restart of the machine: the civil clock, which
//! the configuration says is right, then says how long the stop lasted (record
//! 0030). Durations are measured here with `Instant`, around the broker, so a
//! slow machine widens what is accepted instead of failing.
//!
//! Without time namespaces in the kernel no scenario is played, and without
//! the right to make one only the first half is; when `CI` is set, either
//! refusal fails the test.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;
#[path = "support/recorded.rs"]
mod recorded;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

/// The clock of the second start of a scenario.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Restart {
    Broker,
    Machine,
}

/// `program` on a boot-time clock 1,000 s ahead of that of the machine.
fn in_another_boot(program: &str) -> std::process::Command {
    let mut command = std::process::Command::new("unshare");
    command
        .args(["--user", "--map-current-user", "--time", "--boottime"])
        .args(["1000", program]);
    command
}

/// Whether time namespaces work on this host. When `CI` is set, a missing or
/// refused namespace fails the test instead of silently skipping `Restart::Machine`.
fn time_namespaces(name: &str) -> (bool, bool) {
    let required = std::env::var_os("CI").is_some();
    if !Path::new("/proc/self/timens_offsets").exists() {
        assert!(
            !required,
            "no time namespaces in this kernel: {name} must run in CI"
        );
        eprintln!("no time namespaces in this kernel: {name} is not played");
        return (false, false);
    }
    match in_another_boot("true").output() {
        Ok(tried) if tried.status.success() => (true, true),
        refused => {
            assert!(
                !required,
                "no other boot-time clock for {name} in CI: {refused:?}"
            );
            eprintln!("no other boot-time clock for {name}: {refused:?}");
            (true, false)
        }
    }
}

/// Plays the scenario in the three storage modes at once, on a store of its
/// own each, for both kinds of restart.
fn in_every_mode(name: &str, scenario: fn(&Store)) {
    let (supported, other_boot) = time_namespaces(name);
    if !supported {
        return;
    }
    let mut restarts = vec![Restart::Broker];
    if other_boot {
        restarts.push(Restart::Machine);
    }
    std::thread::scope(|scope| {
        for restart in restarts {
            for mode in ["durable", "log", "volatile"] {
                std::thread::Builder::new()
                    .name(format!("{name}, {mode}, {restart:?}"))
                    .spawn_scoped(scope, move || scenario(&Store::new(name, mode, restart)))
                    .unwrap();
            }
        }
    });
}

/// Plays a cross-boot scenario (`Restart::Machine`) in all three storage modes.
fn in_another_boot_modes(name: &str, scenario: fn(&Store)) {
    let (supported, other_boot) = time_namespaces(name);
    if !supported || !other_boot {
        return;
    }
    std::thread::scope(|scope| {
        for mode in ["durable", "log", "volatile"] {
            std::thread::Builder::new()
                .name(format!("{name}, {mode}, Machine"))
                .spawn_scoped(scope, move || {
                    scenario(&Store::new(name, mode, Restart::Machine))
                })
                .unwrap();
        }
    });
}

struct Store {
    dir: PathBuf,
    mode: &'static str,
    restart: Restart,
}

impl Store {
    fn new(name: &str, mode: &'static str, restart: Restart) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-restart-time-{name}-{mode}-{restart:?}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir");
        std::fs::write(
            dir.join("mosquitto.conf"),
            "listener 1883 127.0.0.1\nallow_anonymous true\nmqttiumd_clock_trusted true\n",
        )
        .expect("configuration");
        Self { dir, mode, restart }
    }

    fn start(&self) -> Broker {
        let events = self.dir.join("events.jsonl");
        let executable = env!("CARGO_BIN_EXE_mqttiumd");
        let again = events.exists();
        let mut child = match self.restart {
            Restart::Machine if again => in_another_boot(executable),
            _ => std::process::Command::new(executable),
        };
        let mut child = child
            .arg("--config")
            .arg(self.dir.join("mosquitto.conf"))
            .arg("--db")
            .arg(self.dir.join("store.sqlite"))
            .args(["--listen", "127.0.0.1:0", "--storage-mode", self.mode])
            .args(match self.mode {
                "volatile" => &["--snapshot-interval", "60"][..],
                _ => &[],
            })
            .arg("--events")
            .arg(&events)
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
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.parse().ok());
        let broker = Broker {
            child: Some(child),
            addr: addr.unwrap_or_else(|| ([127, 0, 0, 1], 0).into()),
            events,
        };
        assert!(addr.is_some(), "unexpected readiness line: {line:?}");
        broker
    }

    /// Rewrites `session_clock.civil` in the stopped SQLite store and returns
    /// the saved `logical` timestamp (nanoseconds).
    fn rewrite_saved_civil(&self, update: impl FnOnce(u64) -> u64) -> u64 {
        let conn = rusqlite::Connection::open(self.dir.join("store.sqlite")).expect("open sqlite");
        let (civil, logical): (Vec<u8>, Vec<u8>) = conn
            .query_row(
                "SELECT civil, logical FROM session_clock WHERE one = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read session_clock");
        let civil = u64::from_be_bytes(civil.try_into().expect("8-byte civil"));
        let logical = u64::from_be_bytes(logical.try_into().expect("8-byte logical"));
        let rows = conn
            .execute(
                "UPDATE session_clock SET civil = ?1 WHERE one = 1",
                [update(civil).to_be_bytes().as_slice()],
            )
            .expect("update session_clock.civil");
        assert_eq!(rows, 1, "expected one session_clock row");
        logical
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
    events: PathBuf,
}

impl Broker {
    /// A clean stop (SIGTERM), which must succeed.
    fn stop(mut self) {
        let mut child = self.child.take().expect("a running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM).unwrap();
        let status = child.wait().unwrap();
        assert!(status.success(), "clean stop: {status}");
    }

    /// `details.<field>` of this run's `session_clock_anchor` event. The
    /// journal is written anew by each run.
    fn clock(&self, field: &str) -> String {
        let line = recorded::recorded("session_clock_anchor", || {
            journal::journal_file_text(&self.events)
                .lines()
                .find(|line| line.contains("\"session_clock_anchor\""))
                .map(str::to_owned)
        });
        let event: serde_json::Value = serde_json::from_str(&line).unwrap();
        event["details"][field].as_str().unwrap().to_owned()
    }

    /// Count of journal lines whose `kind` equals `kind` after startup settled.
    fn event_count(&self, kind: &str) -> usize {
        let _ = self.clock("logical");
        journal::journal_file_text(&self.events)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"].as_str() == Some(kind))
            .count()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn text(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

/// Every packet written here has less than 128 bytes.
fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let length = u8::try_from(body.len()).unwrap();
    assert!(length < 128);
    [&[first, length], body].concat()
}

#[derive(Debug)]
struct Publish {
    payload: String,
    id: Option<u16>,
    duplicate: bool,
    retain: bool,
    /// The Message Expiry Interval it carries.
    remaining: Option<u32>,
    read: Instant,
}

struct Client {
    stream: TcpStream,
    session_present: bool,
}

impl Client {
    /// Clean Start 0 with this Session Expiry Interval, in seconds.
    fn connect(addr: SocketAddr, id: &str, expiry: u32) -> Self {
        Self::with_window(addr, id, expiry, u16::MAX)
    }

    /// `connect`, with this Receive Maximum.
    fn with_window(addr: SocketAddr, id: &str, expiry: u32, window: u16) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut body = Vec::new();
        text("MQTT", &mut body);
        body.extend_from_slice(&[5, 0, 0, 60, 8, 0x11]);
        body.extend_from_slice(&expiry.to_be_bytes());
        body.push(0x21);
        body.extend_from_slice(&window.to_be_bytes());
        text(id, &mut body);
        let mut client = Self {
            stream,
            session_present: false,
        };
        client.send(&packet(0x10, &body));
        let (first, connack) = client.read();
        assert!(first == 0x20 && connack[1] == 0, "{id}: {connack:02x?}");
        client.session_present = connack[0] & 1 == 1;
        client
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn read(&mut self) -> (u8, Vec<u8>) {
        let mut byte = [0u8; 1];
        self.stream.read_exact(&mut byte).expect("packet type");
        let first = byte[0];
        let (mut length, mut shift) = (0usize, 0);
        loop {
            self.stream.read_exact(&mut byte).expect("packet length");
            length |= usize::from(byte[0] & 0x7f) << shift;
            shift += 7;
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; length];
        self.stream.read_exact(&mut body).expect("packet body");
        (first, body)
    }

    /// Ends the connection with DISCONNECT 0x00; returns once the broker
    /// has closed it.
    fn disconnect(mut self) {
        self.send(&[0xe0, 0]);
        let mut rest = Vec::new();
        self.stream.read_to_end(&mut rest).expect("end of stream");
    }

    fn subscribe(&mut self, filter: &str) {
        let mut body = vec![0, 1, 0];
        text(filter, &mut body);
        body.push(2);
        self.send(&packet(0x82, &body));
        let (first, suback) = self.read();
        assert!(first == 0x90 && suback == [0, 1, 0, 2], "{suback:02x?}");
    }

    /// Publishes and completes the exchange. `expiry`: the Message Expiry
    /// Interval, in seconds.
    fn publish(&mut self, topic: &str, payload: &str, qos: u8, retain: bool, expiry: Option<u32>) {
        let mut body = Vec::new();
        text(topic, &mut body);
        body.extend_from_slice(&[0, 9]);
        match expiry {
            Some(seconds) => {
                body.extend_from_slice(&[5, 2]);
                body.extend_from_slice(&seconds.to_be_bytes());
            }
            None => body.push(0),
        }
        body.extend_from_slice(payload.as_bytes());
        self.send(&packet(0x30 | (qos << 1) | u8::from(retain), &body));
        let (first, ack) = self.read();
        assert_eq!(ack[..2], [0, 9], "{first:#04x} {ack:02x?}");
        if qos == 2 {
            assert_eq!(first, 0x50, "{ack:02x?}");
            self.send(&[0x62, 2, 0, 9]);
            let (first, ack) = self.read();
            assert_eq!((first, &ack[..2]), (0x70, &[0, 9][..]));
        } else {
            assert_eq!(first, 0x40, "{ack:02x?}");
        }
    }

    /// The next PUBLISH; it is not acknowledged.
    fn next_publish(&mut self) -> Publish {
        let (first, body) = self.read();
        let read = Instant::now();
        assert_eq!(first & 0xf0, 0x30, "a PUBLISH: {first:#04x} {body:02x?}");
        let mut at = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
        let id = (first & 6 != 0).then(|| {
            at += 2;
            u16::from_be_bytes([body[at - 2], body[at - 1]])
        });
        let properties = usize::from(body[at]);
        at += 1;
        let remaining = match properties {
            0 => None,
            5 if body[at] == 2 => {
                Some(u32::from_be_bytes(body[at + 1..at + 5].try_into().unwrap()))
            }
            _ => panic!("properties not published here: {body:02x?}"),
        };
        Publish {
            payload: String::from_utf8(body[at + properties..].to_vec()).unwrap(),
            id,
            duplicate: first & 8 != 0,
            retain: first & 1 != 0,
            remaining,
            read,
        }
    }

    /// What is received before `last`, sorted by payload.
    fn publishes_before(&mut self, last: &str) -> Vec<Publish> {
        let mut received = Vec::new();
        loop {
            let publish = self.next_publish();
            if publish.payload == last {
                received.sort_by(|a: &Publish, b| a.payload.cmp(&b.payload));
                return received;
            }
            received.push(publish);
        }
    }
}

fn payloads(received: &[Publish]) -> Vec<&str> {
    received.iter().map(|one| one.payload.as_str()).collect()
}

fn sleep_until(instant: Instant) {
    std::thread::sleep(instant.saturating_duration_since(Instant::now()));
}

/// The interval received is `interval` less the time spent in the broker,
/// its stop included (MQTT-3.3.2-6), rounded up to a second: `published`
/// is taken before the publication was sent, and `stopped` is only a part
/// of the wait.
fn assert_remaining(one: &Publish, interval: u32, published: Instant, stopped: Duration) {
    let least = (Duration::from_secs(interval.into()) - (one.read - published)).as_secs();
    let most = (Duration::from_secs(interval.into()) - stopped).as_secs();
    let remaining = u64::from(one.remaining.expect("a Message Expiry Interval"));
    assert!(
        (least..=most).contains(&remaining),
        "{one:?}: {least}..={most} expected of {interval} s"
    );
}

/// Stops the broker, waits for `stopped` and starts it again.
fn restart(store: &Store, broker: Broker, stopped: Duration) -> Broker {
    broker.stop();
    std::thread::sleep(stopped);
    store.start()
}

const STOPPED: Duration = Duration::from_secs(3);

#[test]
fn the_origin_of_the_clock_tells_a_restart_of_the_broker_from_one_of_the_machine() {
    in_every_mode("origin", |store| {
        let broker = store.start();
        let first = (broker.clock("origin_status"), broker.clock("domain"));
        let broker = restart(store, broker, Duration::ZERO);
        let second = (broker.clock("origin_status"), broker.clock("domain"));
        assert_eq!(first.0, "boottime_origin_recognized");
        assert_eq!(second.0, "boottime_origin_recognized");
        assert_eq!(first.1 == second.1, store.restart == Restart::Broker);
        broker.stop();
    });
}

/// 4 s of Session Expiry, and the broker stopped until the fifth: the
/// session has ended. A stop that is not counted leaves it more than 3 s.
#[test]
fn a_session_ends_while_the_broker_is_stopped() {
    in_every_mode("ended", |store| {
        let broker = store.start();
        Client::connect(broker.addr, "ended", 4).disconnect();
        let closed = Instant::now();
        broker.stop();
        sleep_until(closed + Duration::from_secs(5));
        let broker = store.start();
        let client = Client::connect(broker.addr, "ended", 4);
        assert!(
            !client.session_present,
            "a session of 4 s resumed {:?} after its connection ended",
            closed.elapsed()
        );
        broker.stop();
    });
}

/// 9 s of Session Expiry, and the broker stopped for the first four: the
/// session is there at the restart, and ends at its ninth second, not at
/// the thirteenth.
#[test]
fn a_session_keeps_what_is_left_after_a_stop() {
    in_every_mode("left", |store| {
        const EXPIRY: Duration = Duration::from_secs(9);
        let broker = store.start();
        let kept = Client::connect(broker.addr, "kept", 9);
        let ended = Client::connect(broker.addr, "ended", 9);
        let closing = Instant::now();
        kept.disconnect();
        ended.disconnect();
        let closed = Instant::now();
        broker.stop();
        sleep_until(closed + Duration::from_secs(4));
        let broker = store.start();
        let client = Client::connect(broker.addr, "kept", 9);
        let elapsed = closing.elapsed();
        assert!(
            client.session_present || elapsed >= EXPIRY,
            "a session of {EXPIRY:?} was gone {elapsed:?} after its connection ended"
        );
        sleep_until(closed + EXPIRY + Duration::from_secs(1));
        let client = Client::connect(broker.addr, "ended", 9);
        assert!(
            !client.session_present,
            "a session of {EXPIRY:?} resumed {:?} after its connection ended",
            closed.elapsed()
        );
        broker.stop();
    });
}

/// Publications kept for a client that is away over a restart: those whose
/// interval has not passed are delivered, with what is left of it; the one
/// whose interval passed during the stop is not (MQTT-3.3.2-5).
#[test]
fn a_held_message_is_delivered_with_what_is_left() {
    in_every_mode("held", |store| {
        let broker = store.start();
        let mut away = Client::connect(broker.addr, "away", 300);
        away.subscribe("held/#");
        away.disconnect();
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        let published = Instant::now();
        publisher.publish("held/a", "a: QoS 1, 60 s", 1, false, Some(60));
        publisher.publish("held/b", "b: QoS 2, 60 s", 2, false, Some(60));
        publisher.publish("held/c", "c: QoS 1, 2 s", 1, false, Some(2));
        publisher.publish("held/d", "d: QoS 1, for ever", 1, false, None);
        let broker = restart(store, broker, STOPPED);

        let mut back = Client::connect(broker.addr, "away", 300);
        assert!(back.session_present);
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("held/z", "last", 1, false, None);
        let received = back.publishes_before("last");
        assert_eq!(
            payloads(&received),
            ["a: QoS 1, 60 s", "b: QoS 2, 60 s", "d: QoS 1, for ever"]
        );
        assert_remaining(&received[0], 60, published, STOPPED);
        assert_remaining(&received[1], 60, published, STOPPED);
        assert_eq!(received[2].remaining, None);
        broker.stop();
    });
}

/// Publications sent to a client that acknowledged nothing before the
/// restart: sent again with their Packet Identifiers and what is left of
/// their interval.
#[test]
fn an_unacknowledged_message_is_sent_again_with_what_is_left() {
    in_every_mode("unacknowledged", |store| {
        let broker = store.start();
        let mut subscriber = Client::connect(broker.addr, "subscriber", 300);
        subscriber.subscribe("sent/#");
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        let published = Instant::now();
        publisher.publish("sent/a", "a: QoS 1", 1, false, Some(60));
        publisher.publish("sent/b", "b: QoS 2", 2, false, Some(60));
        let mut sent = [subscriber.next_publish(), subscriber.next_publish()];
        sent.sort_by(|a, b| a.payload.cmp(&b.payload));
        subscriber.disconnect();
        let broker = restart(store, broker, STOPPED);

        let mut subscriber = Client::connect(broker.addr, "subscriber", 300);
        assert!(subscriber.session_present);
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("sent/z", "last", 1, false, None);
        let again = subscriber.publishes_before("last");
        assert_eq!(payloads(&again), payloads(&sent));
        for (again, sent) in again.iter().zip(&sent) {
            assert_eq!((again.id, again.duplicate), (sent.id, true), "{again:?}");
            assert_remaining(again, 60, published, STOPPED);
        }
        broker.stop();
    });
}

/// Publications that wait behind a full window, whose interval passes while the
/// broker is stopped: they were never sent, and are not (MQTT-3.3.2-5). The one
/// that filled the window was, and is sent again: its exchange has begun.
#[test]
fn what_waits_behind_a_full_window_ends_with_its_interval() {
    in_every_mode("window", |store| {
        const INTERVAL: u32 = 3;
        let broker = store.start();
        // They come while one client is there, and before the other comes back.
        let mut there = Client::with_window(broker.addr, "there", 300, 1);
        there.subscribe("window/#");
        let mut away = Client::connect(broker.addr, "away", 300);
        away.subscribe("window/#");
        away.disconnect();
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        for number in 1..=4 {
            publisher.publish("window/a", &number.to_string(), 1, false, Some(INTERVAL));
        }
        let published = Instant::now();
        let mut away = Client::with_window(broker.addr, "away", 300, 1);
        for client in [&mut there, &mut away] {
            assert_eq!(client.next_publish().payload, "1");
        }
        // The time to do for the others what may be done.
        publisher.publish("elsewhere", "", 1, false, None);
        std::thread::sleep(Duration::from_millis(300));
        broker.stop();
        sleep_until(published + Duration::from_secs(u64::from(INTERVAL) + 1));
        let broker = store.start();

        let mut clients = ["there", "away"].map(|id| Client::connect(broker.addr, id, 300));
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("window/z", "last", 1, false, None);
        for client in &mut clients {
            assert!(client.session_present);
            let again = client.publishes_before("last");
            assert_eq!(payloads(&again), ["1"]);
            assert!(again[0].duplicate);
        }
        broker.stop();
    });
}

/// Retained publications over a restart, read by a new subscription.
#[test]
fn a_retained_message_is_sent_with_what_is_left() {
    in_every_mode("retained", |store| {
        let broker = store.start();
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        let published = Instant::now();
        publisher.publish("kept/a", "a: 60 s", 1, true, Some(60));
        publisher.publish("kept/b", "b: 2 s", 1, true, Some(2));
        publisher.publish("kept/c", "c: for ever", 1, true, None);
        let broker = restart(store, broker, STOPPED);

        let mut subscriber = Client::connect(broker.addr, "subscriber", 0);
        subscriber.subscribe("kept/#");
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("kept/z", "last", 1, false, None);
        let received = subscriber.publishes_before("last");
        assert_eq!(payloads(&received), ["a: 60 s", "c: for ever"]);
        assert!(received.iter().all(|one| one.retain), "{received:?}");
        assert_remaining(&received[0], 60, published, STOPPED);
        broker.stop();
    });
}

/// Across a boot where the trusted civil clock went backwards by 60 s, the
/// stop is clamped to zero: logical time does not advance or go backwards,
/// nothing expires early, remaining intervals are never inflated, and no
/// `session_clock_stop_not_counted` is emitted.
#[test]
fn a_backward_civil_clock_clamps_the_stop_to_zero() {
    in_another_boot_modes("backward", |store| {
        let broker = store.start();
        let domain1 = broker.clock("domain");
        let mut away = Client::connect(broker.addr, "away", 120);
        away.subscribe("back/q");
        away.disconnect();
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("back/q", "queued", 1, false, Some(100));
        publisher.publish("back/r", "retained", 1, true, Some(140));
        broker.stop();

        let saved_logical = store.rewrite_saved_civil(|civil| civil + 60_000_000_000);

        let broker = store.start();
        assert_eq!(broker.clock("origin_status"), "boottime_origin_recognized");
        assert_ne!(broker.clock("domain"), domain1);
        assert_eq!(
            broker.clock("logical").parse::<u64>().unwrap(),
            saved_logical
        );
        assert_eq!(broker.event_count("session_clock_stop_not_counted"), 0);
        assert_surviving(&broker, "back", 120, 95..=100, 135..=140);
        broker.stop();
    });
}

/// Across a boot where the saved civil clock anchor is unknown (`civil = 0`),
/// the stop is not counted: logical time stays where it was,
/// `session_clock_stop_not_counted` is emitted once, and a session plus its
/// queued and retained messages survive a stop longer than their expiry.
#[test]
fn an_unknown_civil_clock_does_not_count_the_stop_and_reports_it_once() {
    in_another_boot_modes("unknown-anchor", |store| {
        let broker = store.start();
        let domain1 = broker.clock("domain");
        let mut away = Client::connect(broker.addr, "away", 5);
        away.subscribe("unk/q");
        away.disconnect();
        let mut publisher = Client::connect(broker.addr, "publisher", 0);
        publisher.publish("unk/q", "queued", 1, false, Some(5));
        publisher.publish("unk/r", "retained", 1, true, Some(5));
        broker.stop();

        let saved_logical = store.rewrite_saved_civil(|_| 0);
        std::thread::sleep(Duration::from_secs(6));

        let broker = store.start();
        assert_ne!(broker.clock("domain"), domain1);
        assert_eq!(
            broker.clock("logical").parse::<u64>().unwrap(),
            saved_logical
        );
        assert_eq!(broker.event_count("session_clock_stop_not_counted"), 1);
        assert_surviving(&broker, "unk", 60, 1..=5, 1..=5);
        broker.stop();
    });
}

fn assert_surviving(
    broker: &Broker,
    prefix: &str,
    session_expiry: u32,
    queued_range: std::ops::RangeInclusive<u32>,
    retained_range: std::ops::RangeInclusive<u32>,
) {
    let q_topic = format!("{prefix}/q");
    let r_topic = format!("{prefix}/r");
    let mut back = Client::connect(broker.addr, "away", session_expiry);
    assert!(back.session_present);
    let mut publisher = Client::connect(broker.addr, "publisher", 0);
    publisher.publish(&q_topic, "last", 1, false, None);
    let queued = back.publishes_before("last");
    assert_eq!(payloads(&queued), ["queued"]);
    let q_rem = queued[0].remaining.expect("queued remaining");
    assert!(
        queued_range.contains(&q_rem),
        "{q_rem} not in {queued_range:?}"
    );

    let mut obs = Client::connect(broker.addr, "obs", 0);
    obs.subscribe(&r_topic);
    let retained = obs.next_publish();
    assert_eq!(
        (retained.payload.as_str(), retained.retain),
        ("retained", true)
    );
    let r_rem = retained.remaining.expect("retained remaining");
    assert!(
        retained_range.contains(&r_rem),
        "{r_rem} not in {retained_range:?}"
    );
}
