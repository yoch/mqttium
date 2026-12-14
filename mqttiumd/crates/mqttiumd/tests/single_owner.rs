//! The single-owner mode (`--io-threads 0`, the default for plain TCP
//! without delivery shards): what it refuses, and the fairness and timer
//! obligations of running the socket turns on the coordinator thread. The
//! fairness tests also run against the threaded mode (`--io-threads 2`), as
//! the reference.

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

/// A thread's `schedstat`: the time it ran on a CPU and the time it spent
/// runnable but not running, waiting for one, as the kernel accounts them
/// (its first two fields); zero where the kernel does not account them.
fn schedstat(path: &std::path::Path) -> (Duration, Duration) {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut fields = text
        .split_whitespace()
        .map(|field| Duration::from_nanos(field.parse().unwrap_or(0)));
    let ran = fields.next().unwrap_or_default();
    let waited = fields.next().unwrap_or_default();
    (ran, waited)
}

/// The kernel's account of each thread of the broker, and of the measuring
/// thread, so far: a reading to subtract from a later one.
struct Waits {
    /// `(thread id, name, ran, waited)` of every thread of the broker.
    broker: Vec<(u32, String, Duration, Duration)>,
    /// What the measuring thread waited for a CPU.
    measuring: Duration,
}

fn waits(broker: &Broker) -> Waits {
    let pid = broker.child.id();
    let tasks = PathBuf::from(format!("/proc/{pid}/task"));
    let broker = std::fs::read_dir(&tasks)
        .map(|tasks| {
            tasks
                .filter_map(Result::ok)
                .filter_map(|task| {
                    let tid = task.file_name().to_str()?.parse().ok()?;
                    let name = std::fs::read_to_string(task.path().join("comm")).ok()?;
                    let (ran, waited) = schedstat(&task.path().join("schedstat"));
                    Some((tid, name.trim_end().to_owned(), ran, waited))
                })
                .collect()
        })
        .unwrap_or_default();
    Waits {
        broker,
        measuring: schedstat(std::path::Path::new("/proc/thread-self/schedstat")).1,
    }
}

impl Waits {
    /// What each thread of the broker ran and waited between `self` and
    /// `later`.
    fn deltas<'a>(
        &'a self,
        later: &'a Waits,
    ) -> impl Iterator<Item = (u32, &'a str, Duration, Duration)> {
        later.broker.iter().map(|(tid, name, ran, waited)| {
            let (ran_before, waited_before) = self
                .broker
                .iter()
                .find(|(earlier, ..)| earlier == tid)
                .map_or((Duration::ZERO, Duration::ZERO), |(_, _, ran, waited)| {
                    (*ran, *waited)
                });
            (
                *tid,
                name.as_str(),
                ran.saturating_sub(ran_before),
                waited.saturating_sub(waited_before),
            )
        })
    }

    /// The threads on the path of a PINGREQ and of a Keep Alive close: the
    /// broker's coordinator (its main thread) and its transport reactors
    /// (`mqttiumd-io-*`, none in the single-owner mode).
    fn on_path(tid: u32, name: &str, pid: u32) -> bool {
        tid == pid || name.starts_with("mqttiumd-io-")
    }

    /// What the broker did between `self` and `later` on the path of the
    /// quiet peer: the most CPU time one of the threads on that path ran,
    /// less what the measuring thread waited for a CPU meanwhile (the
    /// broker serves the flood while the PINGRESP waits to be read). A
    /// broker that serves the flood's backlog before the quiet peer runs
    /// for as long as the backlog lasts; a machine that stalls every
    /// process, or gives its CPUs to other work, adds nothing to it.
    fn busy_until(&self, later: &Waits, pid: u32) -> Duration {
        self.deltas(later)
            .filter(|(tid, name, ..)| Self::on_path(*tid, name, pid))
            .map(|(_, _, ran, _)| ran)
            .max()
            .unwrap_or_default()
            .saturating_sub(later.measuring.saturating_sub(self.measuring))
    }

    /// What the scheduler withheld between `self` and `later` from the
    /// path of a Keep Alive close: what the coordinator, the reactor that
    /// waited most over that interval and the measuring thread waited for
    /// a CPU. The other threads, the writer and the flood's own reactor
    /// work included, are not on that path and are not counted.
    fn withheld_until(&self, later: &Waits, pid: u32) -> Duration {
        let mut coordinator = Duration::ZERO;
        let mut reactor = Duration::ZERO;
        for (tid, name, _, waited) in self.deltas(later) {
            if tid == pid {
                coordinator = waited;
            } else if Self::on_path(tid, name, pid) {
                reactor = reactor.max(waited);
            }
        }
        coordinator + reactor + later.measuring.saturating_sub(self.measuring)
    }

    /// Every thread's account over the interval, for a report.
    fn report(&self, later: &Waits) -> String {
        let mut each: Vec<String> = self
            .deltas(later)
            .filter(|(_, _, ran, waited)| !ran.is_zero() || !waited.is_zero())
            .map(|(tid, name, ran, waited)| format!("{name}[{tid}] ran {ran:?} waited {waited:?}"))
            .collect();
        each.push(format!(
            "measuring waited {:?}",
            later.measuring.saturating_sub(self.measuring)
        ));
        each.join(", ")
    }
}

/// A quiet client's PINGREQ is answered promptly beside a peer that floods
/// the broker, and a silent client's Keep Alive expires on time under the
/// same load: the inline pass is bounded by bytes and time, and the
/// coordinator's timers run between passes.
///
/// The worst round trip is bounded on what the broker did: the CPU time
/// the busiest thread on the quiet peer's path ran during it
/// (`Waits::busy_until`); the wall clock bounds only the median round
/// trip. A machine that withholds its CPUs, or stalls
/// every process at once (a device flushing what other work wrote), adds
/// to the wall clock and not to that time; a broker that serves the
/// flood's backlog before the quiet peer adds to both. The lateness of the
/// close past the Keep Alive deadline is counted without the time the
/// scheduler withheld from the threads on its path (`Waits::withheld_until`);
/// its lower bound is on the wall clock. The wall-clock figures are
/// reported beside them.
fn quiet_peer_and_timer_under_load(extra: &[&str], name: &str, payload: usize) {
    let broker = start(name, extra);
    let stop = Arc::new(AtomicBool::new(false));
    let workers = flood(broker.addr, stop.clone(), payload);
    thread::sleep(Duration::from_millis(200));
    // Keep Alive 1 s: the broker closes it after one and a half, counted
    // from its CONNECT, which leaves after these readings.
    let silent_since = Instant::now();
    let silent = connect(broker.addr, b"silent", 1);
    // The Keep Alive deadline, 1.5 s after the CONNECT, which left after
    // `silent_since`: what the scheduler withheld is counted from the
    // first reading at or after it.
    let keep_alive = Duration::from_millis(1500);
    let mut withheld_at_deadline = None;
    let quiet = connect(broker.addr, b"quiet", 0);
    let pid = broker.child.id();
    // The broker's time per round trip, the worst one's account, and the
    // wall clock (less the CPU waits on the path) for the report.
    let mut busy = Vec::new();
    let mut worst = Duration::ZERO;
    let mut worst_account = String::new();
    let mut worst_wall = Duration::ZERO;
    let mut rtts = Vec::new();
    let mut silent_closed = None;
    silent
        .set_read_timeout(Some(Duration::from_millis(1)))
        .unwrap();
    while silent_since.elapsed() < Duration::from_secs(4) {
        let before = waits(&broker);
        let at = Instant::now();
        (&quiet).write_all(&[0xc0, 0]).unwrap();
        let mut answer = [0u8; 2];
        (&quiet).read_exact(&mut answer).unwrap();
        assert_eq!(answer, [0xd0, 0]);
        let wall = at.elapsed();
        let after = waits(&broker);
        let ran = before.busy_until(&after, pid);
        if ran > worst {
            worst = ran;
            worst_account = format!("{wall:?} on the wall clock; {}", before.report(&after));
        }
        busy.push(ran);
        worst_wall = worst_wall.max(wall);
        rtts.push(wall.saturating_sub(before.withheld_until(&after, pid)));
        if silent_closed.is_none() && silent_since.elapsed() >= keep_alive {
            withheld_at_deadline.get_or_insert_with(|| (silent_since.elapsed(), waits(&broker)));
        }
        if silent_closed.is_none() {
            let mut byte = [0u8; 1];
            let closed = match (&silent).read(&mut byte) {
                Ok(0) => true,
                Ok(_) => false,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    false
                }
                Err(_) => true,
            };
            if closed {
                let wall = silent_since.elapsed();
                // Late past the deadline by the broker's own time.
                let now = waits(&broker);
                let (from, then) = withheld_at_deadline
                    .take()
                    .unwrap_or((wall, waits(&broker)));
                let late = (wall - from.min(wall)).saturating_sub(then.withheld_until(&now, pid));
                silent_closed = Some((wall, from.min(wall) + late));
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    stop.store(true, Ordering::Relaxed);
    let moved: Vec<u64> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    rtts.sort();
    busy.sort();
    let p99 = busy[busy.len() * 99 / 100];
    let (median_wall, p99_wall) = (rtts[rtts.len() / 2], rtts[rtts.len() * 99 / 100]);
    eprintln!(
        "{name}: flood {} MiB written, {} MiB read; PINGREQ broker time p99 {p99:?}, worst \
         {worst:?}; wall clock less CPU waits median {median_wall:?}, p99 {p99_wall:?}, worst \
         {:?} ({worst_wall:?} on the wall clock) over {} round trips; Keep Alive closed after \
         {silent_closed:?} (wall clock, broker's time); the worst: {worst_account}",
        moved[1] >> 20,
        moved[0] >> 20,
        rtts.last().copied().unwrap_or_default(),
        rtts.len()
    );
    // Debug and instrumented builds move less; this only checks that the
    // flood ran at all while the quiet peer was served.
    assert!(
        moved[1] > 4 << 20,
        "the flood did not load the broker: {moved:?}"
    );
    assert!(
        worst < Duration::from_millis(250),
        "{name}: PINGREQ beside a flood: broker time p99 {p99:?}, worst {worst:?} over {} round \
         trips; the worst: {worst_account}",
        busy.len()
    );
    // On the wall clock, only the median: one stall of the machine holds
    // one round trip, or the few that span it, and leaves the median as
    // it is (stalls of 600 to 900 ms left it under 16 ms).
    assert!(
        median_wall < Duration::from_millis(50),
        "{name}: PINGREQ beside a flood: median round trip {median_wall:?} on the wall clock, \
         less the CPU waits on its path, over {} round trips",
        rtts.len()
    );
    let (wall, closed) = silent_closed.expect("the silent client was never closed");
    assert!(
        wall >= Duration::from_millis(1500) && closed <= Duration::from_millis(2500),
        "{name}: Keep Alive 1 s expired after {wall:?}, {closed:?} of the broker's time, \
         under load"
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
