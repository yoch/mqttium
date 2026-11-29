//! Fairness of the I/O threads beside one busy large-payload connection:
//! a quiet peer's round trip and the Keep Alive deadline of a silent client
//! (ADR 0044: a busy task runs bounded bursts; ADR 0046: Keep Alive runs
//! from the last packet the transport heard).
//!
//! Connections are spread over the I/O threads in the order they are
//! accepted; with two threads the flood's subscriber is on the first, its
//! publisher on the second, and the third connection shares the
//! subscriber's thread.
//!
//! Only an optimised build moves enough bytes for one turn of the flood to
//! cost milliseconds: run them with `cargo test --release`. A debug build
//! passes them without reaching the bound; the unit test
//! `a_task_with_slow_turns_yields_its_thread_after_each_turn` states the
//! rule of the reactor in any build.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-fairness-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir
}

struct Broker {
    child: Child,
    addr: SocketAddr,
    _dir: PathBuf,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start(name: &str, extra: &[&str]) -> Broker {
    let dir = temp_dir(name);
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["--db", dir.join("store.sqlite").to_str().unwrap()])
        .args(["--listen", "127.0.0.1:0"])
        .args(["--events", dir.join("events.jsonl").to_str().unwrap()])
        .args(["--storage-mode", "volatile"])
        .args(extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("readiness line");
    let addr = line
        .strip_prefix("mqttiumd ready ")
        .unwrap_or_else(|| panic!("unexpected readiness line: {line:?}"))
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    Broker {
        child,
        addr,
        _dir: dir,
    }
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

fn text(value: &[u8]) -> Vec<u8> {
    let mut out = (value.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(value);
    out
}

/// An MQTT 3.1.1 client with Clean Session and the given Keep Alive.
fn connect(addr: SocketAddr, id: &[u8], keep_alive: u16) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = text(b"MQTT");
    body.extend_from_slice(&[4, 0x02]);
    body.extend_from_slice(&keep_alive.to_be_bytes());
    body.extend_from_slice(&text(id));
    (&stream).write_all(&packet(0x10, &body)).unwrap();
    let mut connack = [0u8; 4];
    (&stream).read_exact(&mut connack).unwrap();
    assert_eq!(connack, [0x20, 2, 0, 0], "CONNACK");
    stream
}

fn subscribe(stream: &TcpStream, topic: &[u8]) {
    let mut body = vec![0, 1];
    body.extend_from_slice(&text(topic));
    body.push(0);
    (&*stream).write_all(&packet(0x82, &body)).unwrap();
    let mut suback = [0u8; 5];
    (&*stream).read_exact(&mut suback).unwrap();
    assert_eq!(suback, [0x90, 3, 0, 1, 0], "SUBACK");
}

/// A flooding QoS 0 publisher and its subscriber, run until `stop`. `read`
/// counts the bytes the subscriber received.
fn flood(
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    payload: usize,
    read: Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<u64>> {
    let subscriber = connect(addr, b"flood-sub", 0);
    subscribe(&subscriber, b"flood");
    let publisher = connect(addr, b"flood-pub", 0);
    let mut body = text(b"flood");
    body.extend(std::iter::repeat_n(0x5a, payload));
    let one = packet(0x30, &body);
    let copies = (64 * 1024 / one.len()).max(1);
    let burst: Vec<u8> = one
        .iter()
        .copied()
        .cycle()
        .take(one.len() * copies)
        .collect();
    let stop_reader = stop.clone();
    let reader = thread::spawn(move || {
        let mut buffer = vec![0u8; 1 << 16];
        let mut total = 0u64;
        subscriber
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        while !stop_reader.load(Ordering::Relaxed) {
            if let Ok(count) = (&subscriber).read(&mut buffer) {
                total += count as u64;
                read.fetch_add(count as u64, Ordering::Relaxed);
            }
        }
        total
    });
    let writer = thread::spawn(move || {
        let mut sent = 0u64;
        while !stop.load(Ordering::Relaxed) {
            if (&publisher).write_all(&burst).is_err() {
                break;
            }
            sent += burst.len() as u64;
        }
        sent
    });
    vec![reader, writer]
}

/// The single-owner mode refuses what it does not support, at startup,

/// Returns once the flood's subscriber has received 16 MiB: the flood is
/// running on both of its I/O threads.
fn wait_for_flood(read: &AtomicU64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while read.load(Ordering::Relaxed) < 16 << 20 {
        assert!(Instant::now() < deadline, "the flood did not start");
        thread::yield_now();
    }
}

/// A quiet peer beside a flood of 64 KiB QoS 0 publications on the same I/O
/// thread: one busy large-payload connection moves milliseconds of bytes
/// per turn, and its burst of turns ends on a time budget, so the quiet
/// peer's PINGREQ is answered within a few of those turns.
#[test]
fn a_quiet_peer_is_served_beside_a_large_payload_flood() {
    // The quiet peer is the third connection: it shares the I/O thread of
    // the flood's subscriber.
    let broker = start("quiet-64k", &["--io-threads", "2"]);
    let stop = Arc::new(AtomicBool::new(false));
    let read = Arc::new(AtomicU64::new(0));
    let workers = flood(broker.addr, stop.clone(), 64 * 1024, read.clone());
    let quiet = connect(broker.addr, b"quiet", 0);
    wait_for_flood(&read);
    let mut rtts = Vec::new();
    while rtts.len() < 200 {
        let at = Instant::now();
        (&quiet).write_all(&[0xc0, 0]).unwrap();
        let mut answer = [0u8; 2];
        (&quiet).read_exact(&mut answer).unwrap();
        assert_eq!(answer, [0xd0, 0]);
        rtts.push(at.elapsed());
    }
    stop.store(true, Ordering::Relaxed);
    let moved: Vec<u64> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    rtts.sort();
    let p99 = rtts[rtts.len() * 99 / 100];
    let worst = rtts[rtts.len() - 1];
    eprintln!(
        "flood {} MiB written, {} MiB read; PINGREQ p50 {:?}, p99 {p99:?}, worst {worst:?}",
        moved[1] >> 20,
        moved[0] >> 20,
        rtts[rtts.len() / 2]
    );
    assert!(
        moved[1] > 4 << 20,
        "the flood did not load the broker: {moved:?}"
    );
    // Before the time budget, one burst of 64 turns of the flood's
    // subscriber took 350 to 430 ms on the reference x86 host; after it,
    // p99 is about 5 ms there.
    assert!(
        p99 < Duration::from_millis(50) && worst < Duration::from_millis(100),
        "PINGREQ beside a 64 KiB flood: p99 {p99:?}, worst {worst:?}"
    );
}

/// Keep Alive under the same flood (MQTT-3.1.2-24 in 3.1.1, MQTT-3.1.2-22
/// in 5.0): a client silent after its CONNECT is closed one and a half Keep
/// Alive after the broker heard the CONNECT. The close can never come
/// before 1.5 s after the client sent it; it comes late only by the time
/// the CONNECT waited to be read, the 100 ms deadline sweep and the time
/// the close waits to be written.
#[test]
fn keep_alive_closes_a_silent_client_on_time_beside_a_large_payload_flood() {
    // The silent client is the third connection: it shares the I/O thread
    // of the flood's subscriber.
    let broker = start("keep-alive-64k", &["--io-threads", "2"]);
    let stop = Arc::new(AtomicBool::new(false));
    let read = Arc::new(AtomicU64::new(0));
    let workers = flood(broker.addr, stop.clone(), 64 * 1024, read.clone());
    wait_for_flood(&read);
    let sent = Instant::now();
    let silent = connect(broker.addr, b"silent", 1);
    silent
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut byte = [0u8; 1];
    // The close is observed when it happens, not between round trips.
    let read = (&silent).read(&mut byte);
    let closed = sent.elapsed();
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }
    eprintln!("Keep Alive 1 s closed {closed:?} after the CONNECT was sent");
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "the silent client received a byte"
    );
    assert!(
        closed >= Duration::from_millis(1500),
        "Keep Alive 1 s closed after {closed:?}, before one and a half Keep Alive"
    );
    assert!(
        closed <= Duration::from_millis(2000),
        "Keep Alive 1 s closed after {closed:?} beside a 64 KiB flood"
    );
}
