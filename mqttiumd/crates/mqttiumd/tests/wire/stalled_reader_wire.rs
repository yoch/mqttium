//! A broker that stalls is not the peer's slowness: bytes that arrived in
//! time and are read late, after the broker's own stall, are judged as
//! they arrived. Each test stops the whole broker (`SIGSTOP`) while the
//! peer completes what it was sending, continues it past the bound, and
//! reads the answer, in both serving modes (reactor threads, and the
//! single owner).
#![cfg(target_os = "linux")]
use crate::support::{Broker, broker_command, packet, read_packet};

use std::io::Write;
use std::net::TcpStream;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [&["--io-threads", "2"], &["--io-threads", "0"]];

/// Longer than the time of a packet in progress, 5 s in these tests.
const STALL: Duration = Duration::from_secs(6);

fn start_broker(mode: &[&str]) -> Broker {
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
    Broker::start(command.stderr(stderr))
        .in_dir(dir, false)
        .resume_on_drop()
}

impl Broker {
    /// Stops the whole process (`SIGSTOP`) or continues it (`SIGCONT`).
    fn stall_signal(&self, name: &str) {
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
    fn wait_all_stopped(&self) {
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
        self.stall_signal("-STOP");
        self.wait_all_stopped();
        let stopped = Instant::now();
        during();
        thread::sleep(STALL);
        self.stall_signal("-CONT");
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
        let stderr = std::fs::read_to_string(self.dir().join("stderr.log")).unwrap_or_default();
        format!(
            "exit status {status:?} (None: running), closes {closes:?}, journal kept in {}, standard error:\n{stderr}",
            self.dir().display()
        )
    }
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
/// the peer completed it in time. Wherever it is cut: one client for each.
#[test]
fn a_split_publish_completed_during_a_broker_stall_is_acknowledged() {
    let mut body = Vec::new();
    text(b"t", &mut body);
    body.extend_from_slice(&[0, 7, 0]);
    body.extend_from_slice(b"payload");
    let publish = packet(0x32, &body);
    for mode in MODES {
        let broker = start_broker(mode);
        let mut clients = [1usize, 2, 5, 12].map(|split| {
            let mut stream = client(&broker);
            let name = format!("split-{split}");
            stream.write_all(&connect(name.as_bytes(), 30)).unwrap();
            let (first, body) = read_packet(&mut stream).unwrap();
            assert!(first == 0x20 && body[1] == 0, "{mode:?}: CONNACK");
            stream.write_all(&publish[..split]).unwrap();
            (split, stream)
        });
        // The first parts are read before the stall.
        thread::sleep(Duration::from_millis(300));
        broker.stalled(|| {
            for (split, stream) in &mut clients {
                stream.write_all(&publish[*split..]).unwrap();
            }
        });
        for (split, stream) in &mut clients {
            let answer = read_packet(stream);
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
        let mut broker = start_broker(mode);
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
        let mut broker = start_broker(mode);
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

/// A client says DISCONNECT behind a message and closes, without reading what
/// was on its way to it: the next write to it fails. The broker had received the
/// DISCONNECT, which it had not read yet: it publishes no Will.
#[test]
fn a_goodbye_behind_a_write_that_fails_discards_the_will() {
    for mode in MODES {
        let broker = start_broker(mode);
        let opened = |connect: &[u8], filter: &[u8]| {
            let mut stream = client(&broker);
            stream.write_all(connect).unwrap();
            let (first, body) = read_packet(&mut stream).unwrap();
            assert!(first == 0x20 && body[1] == 0, "{mode:?}: CONNACK");
            let mut subscribe = vec![0, 1, 0];
            text(filter, &mut subscribe);
            subscribe.push(0);
            stream.write_all(&packet(0x82, &subscribe)).unwrap();
            assert_eq!(read_packet(&mut stream).unwrap().0, 0x90, "SUBACK");
            stream
        };
        let publish = |topic: &[u8], id: u8, length: usize| {
            let mut body = Vec::new();
            text(topic, &mut body);
            body.extend_from_slice(&[0, id, 0]);
            body.resize(body.len() + length, b'x');
            packet(0x32, &body)
        };
        let mut will = Vec::new();
        text(b"MQTT", &mut will);
        will.extend_from_slice(&[5, 0x06, 0, 0, 0]);
        text(b"leaves", &mut will);
        will.push(0);
        text(b"will", &mut will);
        text(b"gone", &mut will);
        let mut watch = opened(&connect(b"watches", 0), b"will");
        let mut leaves = opened(&packet(0x10, &will), b"flood");
        let mut publisher = opened(&connect(b"publishes", 0), b"nothing");
        // More than the two sockets hold.
        for _ in 0..40 {
            publisher.write_all(&publish(b"flood", 1, 200_000)).unwrap();
            assert_eq!(read_packet(&mut publisher).unwrap().0, 0x40, "PUBACK");
        }
        broker.stall_signal("-STOP");
        broker.wait_all_stopped();
        // Longer than what one turn reads.
        leaves.write_all(&publish(b"mine", 1, 40_000)).unwrap();
        leaves.write_all(&[0xe0, 0]).unwrap();
        thread::sleep(Duration::from_millis(100));
        drop(leaves);
        broker.stall_signal("-CONT");
        let deadline = Instant::now() + Duration::from_secs(10);
        while broker.closed().is_empty() {
            assert!(Instant::now() < deadline, "{mode:?}: never closed");
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(200));
        publisher.write_all(&publish(b"will", 1, 3)).unwrap();
        let (_, seen) = read_packet(&mut watch).unwrap();
        assert!(
            seen.ends_with(b"xxx"),
            "{mode:?}: the Will, closed {:?}",
            broker.closed()
        );
    }
}
