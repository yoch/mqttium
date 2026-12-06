//! The opt-in single-owner mode (`--io-threads 0`): what it refuses, and the
//! fairness and timer obligations of running the socket turns on the
//! coordinator thread. The fairness tests also run against the threaded
//! default, as the reference.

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
        "mqttiumd-single-owner-{name}-{}-{}",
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

fn refusal(extra: &[&str]) -> String {
    let dir = temp_dir("refused");
    let out = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["--db", dir.join("store.sqlite").to_str().unwrap()])
        .args(["--listen", "127.0.0.1:0"])
        .args(["--events", dir.join("events.jsonl").to_str().unwrap()])
        .args(extra)
        .output()
        .expect("run mqttiumd");
    assert!(!out.status.success(), "{extra:?} was accepted");
    String::from_utf8_lossy(&out.stderr).into_owned()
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

/// The bytes per second a flood offers an unoptimised broker (`flood`);
/// an optimised one is offered all it takes.
const DEBUG_FLOOD_RATE: Option<u64> = if cfg!(debug_assertions) {
    Some(32 << 20)
} else {
    None
};

/// A flooding QoS 0 publisher and its subscriber, run until `stop`.
fn flood(addr: SocketAddr, stop: Arc<AtomicBool>, payload: usize) -> Vec<thread::JoinHandle<u64>> {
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
            }
        }
        total
    });
    let writer = thread::spawn(move || {
        let mut sent = 0u64;
        let began = Instant::now();
        while !stop.load(Ordering::Relaxed) {
            if (&publisher).write_all(&burst).is_err() {
                break;
            }
            sent += burst.len() as u64;
            // An unoptimised broker takes a 64 KiB publication in about a
            // millisecond, a turn of the flood in tens: there the offered
            // load is capped, so that the flood loads the broker without
            // saturating it, and the bounds below keep their meaning.
            if let Some(rate) = DEBUG_FLOOD_RATE {
                let due = Duration::from_secs_f64(sent as f64 / rate as f64);
                if let Some(ahead) = due.checked_sub(began.elapsed()) {
                    thread::sleep(ahead);
                }
            }
        }
        sent
    });
    vec![reader, writer]
}

/// The single-owner mode refuses what it does not support, at startup,
/// with a reason, instead of half supporting it.
#[test]
fn single_owner_refuses_tls_and_delivery_shards_at_startup() {
    let shards = refusal(&["--io-threads", "0", "--delivery-shards", "1"]);
    assert!(shards.contains("--io-threads 0"), "{shards}");
    let tls = refusal(&[
        "--io-threads",
        "0",
        "--tls-cert",
        "/nonexistent/cert",
        "--tls-key",
        "/nonexistent/key",
        "--client-ca",
        "/nonexistent/ca",
        "--identities",
        "/nonexistent/identities",
    ]);
    assert!(tls.contains("--io-threads 0"), "{tls}");
}

/// A quiet client's PINGREQ is answered promptly beside a peer that floods
/// the broker, and a silent client's Keep Alive expires on time under the
/// same load: the inline pass is bounded by bytes and time, and the
/// coordinator's timers run between passes.
fn quiet_peer_and_timer_under_load(extra: &[&str], name: &str, payload: usize) {
    let broker = start(name, extra);
    let stop = Arc::new(AtomicBool::new(false));
    let workers = flood(broker.addr, stop.clone(), payload);
    thread::sleep(Duration::from_millis(200));
    // Keep Alive 1 s: the broker closes it after one and a half.
    let silent = connect(broker.addr, b"silent", 1);
    let silent_since = Instant::now();
    let quiet = connect(broker.addr, b"quiet", 0);
    let mut worst = Duration::ZERO;
    let mut rtts = Vec::new();
    let mut silent_closed = None;
    silent
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    while silent_since.elapsed() < Duration::from_secs(4) {
        let at = Instant::now();
        (&quiet).write_all(&[0xc0, 0]).unwrap();
        let mut answer = [0u8; 2];
        (&quiet).read_exact(&mut answer).unwrap();
        assert_eq!(answer, [0xd0, 0]);
        let rtt = at.elapsed();
        worst = worst.max(rtt);
        rtts.push(rtt);
        if silent_closed.is_none() {
            let mut byte = [0u8; 1];
            match (&silent).read(&mut byte) {
                Ok(0) => silent_closed = Some(silent_since.elapsed()),
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => silent_closed = Some(silent_since.elapsed()),
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    stop.store(true, Ordering::Relaxed);
    let moved: Vec<u64> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    rtts.sort();
    let p99 = rtts[rtts.len() * 99 / 100];
    eprintln!(
        "{name}: flood {} MiB written, {} MiB read; PINGREQ p99 {p99:?}, worst {worst:?} \
         over {} round trips; Keep Alive closed after {silent_closed:?}",
        moved[1] >> 20,
        moved[0] >> 20,
        rtts.len()
    );
    // Debug and instrumented builds move less; this only checks that the
    // flood ran at all while the quiet peer was served.
    assert!(
        moved[1] > 4 << 20,
        "the flood did not load the broker: {moved:?}"
    );
    assert!(
        worst < Duration::from_millis(250) && p99 < Duration::from_millis(50),
        "{name}: PINGREQ beside a flood: p99 {p99:?}, worst {worst:?} over {} round trips",
        rtts.len()
    );
    let closed = silent_closed.expect("the silent client was never closed");
    assert!(
        closed >= Duration::from_millis(1400) && closed <= Duration::from_millis(2500),
        "{name}: Keep Alive 1 s expired after {closed:?} under load"
    );
}

#[test]
fn single_owner_serves_a_quiet_peer_and_its_timers_beside_a_flood() {
    quiet_peer_and_timer_under_load(&["--io-threads", "0"], "inline", 1024);
}

#[test]
fn threaded_serves_a_quiet_peer_and_its_timers_beside_a_flood() {
    quiet_peer_and_timer_under_load(&["--io-threads", "2"], "threaded", 1024);
}

/// The same with 64 KiB publications: one busy large-payload peer moves many
/// bytes per turn, and the per-turn inline budget still serves the quiet
/// peer and the Keep Alive deadline within the bounds.
#[test]
fn single_owner_serves_a_quiet_peer_and_its_timers_beside_a_large_payload_flood() {
    quiet_peer_and_timer_under_load(&["--io-threads", "0"], "inline-64k", 64 * 1024);
}

#[test]
fn threaded_serves_a_quiet_peer_and_its_timers_beside_a_large_payload_flood() {
    quiet_peer_and_timer_under_load(&["--io-threads", "2"], "threaded-64k", 64 * 1024);
}

/// A burst of connects: 200 clients connect at once; each gets its CONNACK
/// and a PINGRESP within the bounds.
fn connect_burst(extra: &[&str], name: &str) {
    // The instrumented build bounds connections to 16 by default: the
    // burst sizes its own limit.
    let mut args = extra.to_vec();
    args.extend(["--max-connections", "256"]);
    let broker = start(name, &args);
    let addr = broker.addr;
    let start = Instant::now();
    let clients: Vec<_> = (0..200)
        .map(|index| {
            thread::spawn(move || {
                let stream = connect(addr, format!("burst-{index}").as_bytes(), 0);
                (&stream).write_all(&[0xc0, 0]).unwrap();
                let mut answer = [0u8; 2];
                (&stream).read_exact(&mut answer).unwrap();
                assert_eq!(answer, [0xd0, 0]);
                stream
            })
        })
        .collect();
    let streams: Vec<_> = clients.into_iter().map(|c| c.join().unwrap()).collect();
    let took = start.elapsed();
    eprintln!("{name}: 200 connects and PINGREQs in {took:?}");
    assert_eq!(streams.len(), 200);
    assert!(
        took < Duration::from_secs(5),
        "{name}: the connect burst took {took:?}"
    );
}

#[test]
fn single_owner_serves_a_burst_of_connects() {
    connect_burst(&["--io-threads", "0"], "inline-burst");
}

#[test]
fn threaded_serves_a_burst_of_connects() {
    connect_burst(&["--io-threads", "2"], "threaded-burst");
}

/// Single-owner mode (`--io-threads 0`) with the real threaded durable writer
/// (zero periodic writer wake-ups): QoS 1 publications flush their deferred
/// writer wake at the end of the coordinator pass so both PUBACKs and
/// subscriber deliveries complete promptly.
#[test]
fn single_owner_durable_qos1_flushes_writer_wake_without_periodic_poll() {
    let dir = temp_dir("durable-qos1-wake");
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["--db", dir.join("store.sqlite").to_str().unwrap()])
        .args(["--listen", "127.0.0.1:0"])
        .args(["--events", dir.join("events.jsonl").to_str().unwrap()])
        .args(["--storage-mode", "durable"])
        .args(["--io-threads", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("readiness line");
    let addr: SocketAddr = line
        .strip_prefix("mqttiumd ready ")
        .unwrap_or_else(|| panic!("unexpected readiness line: {line:?}"))
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let _broker = Broker {
        child,
        addr,
        _dir: dir,
    };

    let sub = connect(addr, b"so-dur-sub", 0);
    // Subscribe at QoS 1 so the broker commits both the inbound admission and
    // the outbound delivery claim/finish through the threaded SQLite writer.
    let mut sub_body = vec![0, 1];
    sub_body.extend_from_slice(&text(b"t"));
    sub_body.push(1);
    (&sub).write_all(&packet(0x82, &sub_body)).unwrap();
    let mut suback = [0u8; 5];
    (&sub).read_exact(&mut suback).unwrap();
    assert_eq!(suback, [0x90, 3, 0, 1, 1], "SUBACK QoS 1");

    let pub_stream = connect(addr, b"so-dur-pub", 0);
    pub_stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    sub.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    // Warm up one complete QoS 1 round-trip and pause briefly so session open,
    // initial work/will discovery, and the first finish all settle and the
    // durable writer thread goes to sleep before the measured burst.
    {
        let mut body = text(b"t");
        body.extend_from_slice(&1u16.to_be_bytes());
        body.extend_from_slice(b"warmup");
        (&pub_stream).write_all(&packet(0x32, &body)).unwrap();
        let mut puback = [0u8; 4];
        (&pub_stream)
            .read_exact(&mut puback)
            .unwrap_or_else(|e| panic!("warmup PUBACK timed out/failed (sleeping writer?): {e}"));
        assert_eq!(puback, [0x40, 2, 0, 1], "warmup PUBACK");
        let mut hdr = [0u8; 2];
        (&sub).read_exact(&mut hdr).unwrap();
        let mut payload = vec![0u8; usize::from(hdr[1])];
        (&sub).read_exact(&mut payload).unwrap();
        let topic_len = usize::from(u16::from_be_bytes([payload[0], payload[1]]));
        let out_pid = &payload[2 + topic_len..4 + topic_len];
        (&sub)
            .write_all(&[0x40, 2, out_pid[0], out_pid[1]])
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
    }

    let started = Instant::now();
    for pid in 2u16..=5 {
        let mut body = text(b"t");
        body.extend_from_slice(&pid.to_be_bytes());
        body.extend_from_slice(b"hello");
        (&pub_stream).write_all(&packet(0x32, &body)).unwrap();
    }
    for pid in 2u16..=5 {
        let mut puback = [0u8; 4];
        (&pub_stream)
            .read_exact(&mut puback)
            .unwrap_or_else(|e| panic!("PUBACK {pid} timed out/failed (sleeping writer?): {e}"));
        assert_eq!(
            puback,
            [0x40, 2, (pid >> 8) as u8, (pid & 0xff) as u8],
            "PUBACK {pid}"
        );
    }
    for _ in 2..=5 {
        let mut hdr = [0u8; 2];
        (&sub).read_exact(&mut hdr).unwrap();
        assert_eq!(hdr[0] & 0xf0, 0x30, "delivered PUBLISH");
        let rem = usize::from(hdr[1]);
        let mut payload = vec![0u8; rem];
        (&sub).read_exact(&mut payload).unwrap();
        let topic_len = usize::from(u16::from_be_bytes([payload[0], payload[1]]));
        let out_pid = &payload[2 + topic_len..4 + topic_len];
        (&sub)
            .write_all(&[0x40, 2, out_pid[0], out_pid[1]])
            .unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "single-owner durable QoS 1 stalled: {:?}",
        started.elapsed()
    );
}
