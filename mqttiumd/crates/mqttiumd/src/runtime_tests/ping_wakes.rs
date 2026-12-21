//! The coordinator's wake-ups for an idle connection that pings, in both
//! serving modes: the threaded default and the single-owner mode
//! (`--io-threads 0`, a process-wide selection, so its run is a child
//! process of this test binary). A measurement, run on demand
//! (`--ignored`): its run is real, on the wall clock. That a ping leaves
//! no queue above its idle capacity and arms no idle shrink holds only
//! while the coordinator takes each packet and write receipt before the
//! next ping, 600 ms later, which a loaded machine does not promise
//! (two receipts queued grow a queue, legitimately). The decision itself
//! is kept, on a frozen clock, in `idle_shrink_wake`.
//!
//! A real run on the log store serves one client over TCP that connects
//! with a Keep Alive of a minute and then sends a PINGREQ every 600 ms. The
//! serving loop records each of its wake-ups (`start::WakeCensus`): what
//! ended the wait (a signal, a socket event of the single-owner poll, or
//! its time bound, named by the connection deadline that set it) and what
//! the passes after it did. The census over the pings is reported per
//! ping by cause.
use super::*;
use crate::runtime::start::{CensusWake, WAKE_CENSUS, WakeCensus, run_inner};
use std::collections::BTreeMap;

/// Set in the child process that runs the single-owner census.
const CHILD: &str = "MQTTIUMD_PING_WAKES_CHILD";
const PINGS: u32 = 6;
/// The capacity a queue keeps when idle: one element, what one ping puts
/// in each of the three.
const IDLE_CAPACITY: usize = 1;
const PERIOD: Duration = Duration::from_millis(600);

/// The wake-ups of one run, per cause: how many, how many found nothing
/// to do (no progress, no shrink), how many shrank queues; and the bytes
/// the shrinks released.
#[derive(Debug, Default)]
struct Tally {
    by_cause: BTreeMap<String, [u64; 3]>,
    shrinks: u64,
    released: usize,
    /// The queues' capacities (incoming, written, outgoing) at the last
    /// wait before the first ping and at the last wait of the census.
    capacities: [[usize; 3]; 2],
}

impl Tally {
    fn of(wakes: &[CensusWake], census: &WakeCensus) -> Self {
        let mut tally = Self {
            shrinks: census.shrinks,
            released: census.released,
            ..Self::default()
        };
        for wake in wakes {
            let counts = tally.by_cause.entry(wake.cause.clone()).or_default();
            counts[0] += 1;
            if !wake.progress && wake.shrinks == 0 {
                counts[1] += 1;
            }
            if wake.shrinks != 0 {
                counts[2] += 1;
            }
        }
        tally
    }

    /// One line per cause: wake-ups per ping, then those that did nothing
    /// and those that shrank, per ping.
    fn report(&self) -> String {
        let per = |n: u64| f64::from(u32::try_from(n).unwrap()) / f64::from(PINGS);
        let mut lines = Vec::new();
        let mut total = 0;
        for (cause, [wakes, nothing, shrank]) in &self.by_cause {
            total += wakes;
            lines.push(format!(
                "  {cause:<22} {:>5.2}/ping  nothing {:>5.2}/ping  shrank {:>5.2}/ping",
                per(*wakes),
                per(*nothing),
                per(*shrank)
            ));
        }
        lines.push(format!("  total                  {:>5.2}/ping", per(total)));
        lines.push(format!(
            "  queue capacities (incoming, written, outgoing) {:?} before the pings, {:?} after; elements of {:?} bytes",
            self.capacities[0],
            self.capacities[1],
            [
                std::mem::size_of::<net::Incoming>(),
                std::mem::size_of::<net::Written>(),
                std::mem::size_of::<net::Write>(),
            ]
        ));
        lines.push(format!(
            "  shrinks {} releasing {} bytes ({} per shrink)",
            self.shrinks,
            self.released,
            self.released
                .checked_div(usize::try_from(self.shrinks).unwrap())
                .unwrap_or(0)
        ));
        lines.join("\n")
    }

    /// Wake-ups bounded by the idle shrink deadline: (all, doing nothing).
    fn idle_shrink_timeouts(&self) -> (u64, u64) {
        self.by_cause
            .get("timeout:IdleShrink")
            .map_or((0, 0), |c| (c[0], c[1]))
    }
}

/// The address the run in `events` announced ready on.
fn ready_address(events: &Path) -> std::net::SocketAddr {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let text = super::journal_file_text(events);
        if let Some(address) = text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["kind"] == "ready")
            .and_then(|event| event["details"]["address"].as_str().map(str::to_owned))
        {
            return address.parse().unwrap();
        }
        assert!(Instant::now() < deadline, "the run never announced ready");
        thread::sleep(Duration::from_millis(5));
    }
}

/// The client: an MQTT 3.1.1 CONNECT with a Keep Alive of 60 s, three
/// pings past the handshake, then `PINGS` exchanges `PERIOD` apart. Returns the census window: from
/// the first PINGREQ to `PERIOD` after the last.
fn pinger(address: std::net::SocketAddr) -> (Instant, Instant) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    let mut connect = vec![0x10, 17, 0, 4];
    connect.extend_from_slice(b"MQTT");
    connect.extend_from_slice(&[4, 0x02, 0, 60, 0, 5]);
    connect.extend_from_slice(b"pings");
    stream.write_all(&connect).unwrap();
    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).unwrap();
    assert_eq!(connack, [0x20, 2, 0, 0], "CONNACK");
    // Past the handshake, which frees a queue's array once it is drained
    // until three elements went through it.
    for _ in 0..3 {
        thread::sleep(PERIOD);
        stream.write_all(&[0xc0, 0]).unwrap();
        let mut pingresp = [0u8; 2];
        stream.read_exact(&mut pingresp).unwrap();
    }
    thread::sleep(PERIOD);
    let start = Instant::now();
    for _ in 0..PINGS {
        stream.write_all(&[0xc0, 0]).unwrap();
        let mut pingresp = [0u8; 2];
        stream.read_exact(&mut pingresp).unwrap();
        assert_eq!(pingresp, [0xd0, 0], "PINGRESP");
        thread::sleep(PERIOD);
    }
    (start, Instant::now())
}

/// One census run in the mode this process selected.
fn census_run() -> Tally {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open(&event_path).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut writer = Writer::spawn_configured_sharded(
        directory.0.join("store.sqlite"),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        None,
        false,
        crate::writer::StorageMode::Log,
        0,
    )
    .unwrap();
    let settles = SETTLES_IN_TESTS.with(|s| s.replace(true));
    WAKE_CENSUS.with(|c| *c.borrow_mut() = Some(WakeCensus::default()));
    let (result, window) = thread::scope(|scope| {
        let client = scope.spawn(|| {
            let window = pinger(ready_address(&event_path));
            cancel.store(true, Ordering::Relaxed);
            window
        });
        let result = run_inner(
            &"127.0.0.1:0".parse().unwrap(),
            Hooks::default(),
            &events,
            cancel.clone(),
            StoreHandle::Threaded(&mut writer),
            None,
            None,
            Limits::BOUNDED,
            0,
        );
        (result, client.join().unwrap())
    });
    let census = WAKE_CENSUS.with(|c| c.borrow_mut().take()).unwrap();
    SETTLES_IN_TESTS.with(|s| s.set(settles));
    finish_startup_writer(&mut writer);
    assert!(result.is_ok(), "the census run failed: {:?}", result.err());
    let (from, to) = window;
    let wakes: Vec<_> = census
        .wakes
        .iter()
        .filter(|wake| wake.at >= from && wake.at < to)
        .cloned()
        .collect();
    let mut tally = Tally::of(&wakes, &census);
    let at = |instant: Instant| {
        census
            .capacities
            .iter()
            .take_while(|(at, _)| *at < instant)
            .last()
            .map_or([0; 3], |(_, capacities)| *capacities)
    };
    tally.capacities = [at(from), at(to)];
    tally
}

/// The single-owner census, run in a child process of this test binary.
fn single_owner_census(test: &str) -> Option<Tally> {
    if std::env::var_os(CHILD).is_some() {
        crate::net::configure_single_owner();
        let tally = census_run();
        for (cause, [wakes, nothing, shrank]) in &tally.by_cause {
            println!("CENSUS {cause} {wakes} {nothing} {shrank}");
        }
        println!("SHRINKS {} {}", tally.shrinks, tally.released);
        for (n, capacities) in tally.capacities.iter().enumerate() {
            println!(
                "CAPACITIES {n} {} {} {}",
                capacities[0], capacities[1], capacities[2]
            );
        }
        return None;
    }
    let output = crate::child_spawns::output(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                test,
                "--include-ignored",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(CHILD, "1"),
    )
    .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "the single-owner census failed: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut tally = Tally::default();
    for line in stdout.lines() {
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            ["CENSUS", cause, wakes, nothing, shrank] => {
                tally.by_cause.insert(
                    (*cause).to_owned(),
                    [
                        wakes.parse().unwrap(),
                        nothing.parse().unwrap(),
                        shrank.parse().unwrap(),
                    ],
                );
            }
            ["CAPACITIES", n, incoming, written, outgoing] => {
                tally.capacities[n.parse::<usize>().unwrap()] = [
                    incoming.parse().unwrap(),
                    written.parse().unwrap(),
                    outgoing.parse().unwrap(),
                ];
            }
            ["SHRINKS", shrinks, released] => {
                tally.shrinks = shrinks.parse().unwrap();
                tally.released = released.parse().unwrap();
            }
            _ => {}
        }
    }
    assert!(
        !tally.by_cause.is_empty(),
        "no census from the child: {stdout}"
    );
    Some(tally)
}

/// The census of the threaded mode, reported.
#[test]
#[ignore = "a measurement on the wall clock, run on demand"]
fn ping_wakes_threaded() {
    let tally = census_run();
    eprintln!("threaded, {PINGS} pings:\n{}", tally.report());
    check(&tally);
}

/// The census of the single-owner mode, reported.
#[test]
#[ignore = "a measurement on the wall clock, run on demand"]
fn ping_wakes_single_owner() {
    let Some(tally) = single_owner_census("runtime::tests::ping_wakes::ping_wakes_single_owner")
    else {
        return;
    };
    eprintln!("single-owner, {PINGS} pings:\n{}", tally.report());
    check(&tally);
}

/// What every census must show: no wake-up of the idle shrink, and no
/// queue grown by the pings. A ping grows no queue beyond its idle
/// capacity, which the handshake left allocated: it allocates nothing and
/// there is nothing to shrink.
fn check(tally: &Tally) {
    let [before, after] = tally.capacities;
    assert_eq!(
        before, after,
        "the pings changed the queues' capacities (incoming, written, outgoing)"
    );
    assert!(
        after.iter().all(|&capacity| capacity <= IDLE_CAPACITY),
        "queues above their idle capacity after the pings: {after:?}"
    );
    let (wakes, nothing) = tally.idle_shrink_timeouts();
    assert_eq!(
        (wakes, nothing),
        (0, 0),
        "idle shrink wake-ups (all, finding nothing due) over {PINGS} pings"
    );
}
