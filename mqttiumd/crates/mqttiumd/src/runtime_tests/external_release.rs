//! Each global refusal of the sink that a producer outside the coordinator
//! releases wakes the coordinator from an actual wait. Without the 20 ms
//! tick (`UNCAPPED_IDLE`), the coordinator is served as its threaded loop
//! is until a pass ends in a wait with the refusal standing; another
//! thread then releases only the named producer while the coordinator
//! waits on its `Wake`, and the oldest operation behind the refusal must
//! complete. A producer that does not signal leaves the coordinator
//! asleep: the wait the test allows it ends long after the release.
use super::*;
use std::sync::atomic::AtomicBool;

/// The 20 ms tick removed and the message-expiry sweeps skipped while the
/// store holds no expiring message, for this thread until dropped.
struct Untick(bool, bool);

impl Untick {
    fn on() -> Self {
        Self(
            UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true)),
            SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)),
        )
    }
}

impl Drop for Untick {
    fn drop(&mut self) {
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(self.0));
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.1));
    }
}

/// A client connected with no Keep Alive, whose session outlives its
/// connection unless `expiry` says otherwise.
fn connected(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        expiry,
        ..connect_packet(client_id)
    };
    runtime.connect(generation, connect).unwrap();
    until(runtime, |r| r.session_requests.is_empty());
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    (generation, client)
}

/// What the releasing thread tells the coordinator's test: when it
/// released the producer, and when the test is over.
#[derive(Clone, Default)]
struct Release {
    at: Arc<std::sync::Mutex<Option<Instant>>>,
    over: Arc<AtomicBool>,
}

impl Release {
    fn released(&self) {
        *self.at.lock().unwrap() = Some(Instant::now());
    }

    fn at(&self) -> Option<Instant> {
        *self.at.lock().unwrap()
    }

    fn over(&self) -> bool {
        self.over.load(Ordering::SeqCst)
    }
}

/// How long the coordinator may sleep after the release before the case
/// fails: a producer's signal ends its wait at once.
const WOKEN_WITHIN: Duration = Duration::from_secs(1);
/// How far the instant of the wait the case starts from must be, at
/// least: no instant but a signal ends it within `WOKEN_WITHIN`.
const QUIET: Duration = Duration::from_secs(2);

/// The case: serves the coordinator until a pass ends in a wait with
/// `standing` true and no time bound within `quiet`; starts
/// `release` on another thread, which records the release
/// (`Release::released`) before it releases the producer, since the
/// coordinator may run as soon as the producer is released, and may go on
/// serving it until the case is over;
/// requires the coordinator, waiting on its `Wake` meanwhile, to be woken
/// within `WOKEN_WITHIN` of the release, and within half of `quiet`; then
/// serves it, with its waits, until `done`.
fn released_from_a_wait(
    runtime: &mut Runtime<'_>,
    what: &str,
    quiet: Duration,
    standing: impl Fn(&Runtime<'_>) -> bool,
    release: impl FnOnce(Release) + Send + 'static,
    mut done: impl FnMut(&mut Runtime<'_>) -> bool,
) {
    let _untick = Untick::on();
    // The waits of the first passes may end at instants of their own (a
    // maintenance owed after a step): the case starts from a wait that
    // nothing but a signal ends within `WOKEN_WITHIN`.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut last = None;
    let until = loop {
        let now = Instant::now();
        assert!(
            now < deadline,
            "{what}: no wait with the refusal standing and no near instant; last {last:?}; Will discovery owed {}, {:?} since its scan, {:?} since the message-expiry scan; {}",
            runtime.owner.will_discovery_owed(),
            runtime.last_will_scan.elapsed(),
            runtime.message_expiry_scan.elapsed(),
            runtime.rest_report()
        );
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let end = runtime.after_pass(idle, true, now);
        let Some(until) = end.wait_until() else {
            continue;
        };
        if standing(runtime) {
            last = Some((end, until.map(|until| until.saturating_duration_since(now))));
            if until.is_none_or(|until| until > now + quiet) {
                break until;
            }
        }
        runtime
            .wake
            .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
    };
    let signal = Release::default();
    let releaser = {
        let signal = signal.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            release(signal);
        })
    };
    let asleep = Instant::now() + WOKEN_WITHIN * 4;
    let woken = loop {
        let bound = until.map_or(asleep, |until| until.min(asleep));
        runtime.wake.wait_until(Some(bound));
        let now = Instant::now();
        if let Some(released) = signal.at() {
            break now.saturating_duration_since(released);
        }
        assert!(now < asleep, "{what}: the releasing thread did not release");
        // A signal from before the release: the refusal still stands.
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let _ = runtime.after_pass(idle, true, now);
        assert!(standing(runtime), "{what}: released before the release");
    };
    assert!(
        woken < WOKEN_WITHIN.min(quiet / 2),
        "{what}: the coordinator slept {woken:?} after the release; {}",
        runtime.rest_report()
    );
    let (completed, end) =
        super::page_admission::served(runtime, Duration::from_secs(5), |r| done(r));
    signal.over.store(true, Ordering::SeqCst);
    releaser.join().unwrap();
    assert!(
        completed,
        "{what}: the operation behind the refusal did not complete ({end:?}); {}",
        runtime.rest_report()
    );
}

/// Whether `client` has received `count` frames of `kind` in all, its
/// frames so far added to `seen`.
fn arrived(client: &mut TcpStream, seen: &mut Vec<u8>, kind: u8, count: usize) -> bool {
    seen.extend(
        super::page_admission::received(client)
            .into_iter()
            .map(|(first, _)| first),
    );
    seen.iter().filter(|first| **first == kind).count() >= count
}

/// The releasing side of a writer lane the test holds: takes the first
/// request alone, which frees the lane's one place and signals its space,
/// and withholds it from the writer until the coordinator has submitted
/// the next one, so that no answer of the writer can be what woke the
/// coordinator; then forwards everything to the writer until the case is
/// over. Whether the next submission was seen with the first withheld is
/// recorded in `seen`.
fn take_first_and_withhold<T>(
    lane: crate::wake::LaneReceiver<T>,
    writer: crate::wake::Signalled<T>,
    seen: Arc<AtomicBool>,
) -> impl FnOnce(Release) + Send + 'static
where
    T: Send + 'static,
{
    move |release| {
        release.released();
        let first = lane
            .try_recv()
            .ok()
            .expect("the lane holds the first request");
        let limit = Instant::now() + WOKEN_WITHIN * 4;
        while !lane.ready_to_receive() && Instant::now() < limit && !release.over() {
            thread::sleep(Duration::from_millis(1));
        }
        seen.store(lane.ready_to_receive(), Ordering::SeqCst);
        let forward = |mut request: T| loop {
            match writer.try_send(request) {
                Ok(()) => return true,
                Err(TrySendError::Full(back)) => {
                    request = back;
                    thread::sleep(Duration::from_millis(1));
                }
                Err(TrySendError::Disconnected(_)) => return false,
            }
        };
        if !forward(first) {
            return;
        }
        while !release.over() {
            while let Ok(request) = lane.try_recv() {
                if !forward(request) {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(1));
        }
    }
}

/// The writer consuming its channel of business requests. The coordinator's
/// business lane, built as the writer builds it
/// (`writer::owner_request_lanes`, signalling the coordinator's `Wake` for
/// space) but of one place, holds a publisher's first QoS 1 `Persist`; the
/// second is refused for want of room and stands at the head of the box.
/// The release: the first request is taken, and withheld from the writer
/// until the second is submitted. Both PUBACKs must then arrive.
#[test]
fn the_writer_reading_its_channel_releases_a_full_channel() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut client) = connected(runtime, b"lane-publisher", SessionExpiry::Never);
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(1, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        let seen = Arc::new(AtomicBool::new(false));
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'l', 0, id, 0, b'v'])
                .unwrap();
        }
        let mut frames = Vec::new();
        released_from_a_wait(
            runtime,
            "business channel",
            QUIET,
            |r| {
                r.owner
                    .outbox()
                    .pending()
                    .any(|effect| matches!(effect.effect(), Effect::Persist { .. }))
            },
            take_first_and_withhold(lane, original.clone(), seen.clone()),
            |_| arrived(&mut client, &mut frames, 0x40, 2),
        );
        assert!(
            seen.load(Ordering::SeqCst),
            "the second request was not submitted while the first was withheld"
        );
        runtime.writer.threaded_mut().sender = original;
    });
}

/// The writer consuming its control channel. The coordinator's control
/// lane, built as the writer builds it but of one place, holds a first
/// client's session open (its Will barrier); a second client's is refused
/// for want of room and stands at the head of the box. The release: the
/// first request is taken, and withheld from the writer until the second
/// is submitted. Both CONNACKs must then arrive.
#[test]
fn the_writer_reading_its_control_channel_releases_a_full_one() {
    with_runtime(128, |runtime, _| {
        let requests = crate::wake::Wake::new();
        let (_business, (held, lane)) =
            crate::writer::owner_request_lanes(1, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
        let seen = Arc::new(AtomicBool::new(false));
        let mut clients = Vec::new();
        for client_id in [&b"control-first"[..], b"control-second"] {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(client_id)
            };
            runtime.connect(generation, connect).unwrap();
            clients.push((client, Vec::new()));
        }
        released_from_a_wait(
            runtime,
            "control channel",
            QUIET,
            |r| {
                !r.session_requests.is_empty()
                    || r.owner
                        .outbox()
                        .pending()
                        .any(|effect| matches!(effect.effect(), Effect::Persist { .. }))
            },
            take_first_and_withhold(lane, original.clone(), seen.clone()),
            |_| {
                clients
                    .iter_mut()
                    .all(|(client, seen)| arrived(client, seen, 0x20, 1))
            },
        );
        assert!(
            seen.load(Ordering::SeqCst),
            "the second request was not submitted while the first was withheld"
        );
        runtime.writer.threaded_mut().control_sender = original;
    });
}

/// A transport's write completion. The coordinator's frames are limited to
/// one: a PINGRESP to a first connection, whose output the test holds,
/// holds it until the transport reports its completion; a second
/// connection's PINGRESP is refused and stands at the head of the box.
/// The release: the first transport writes its output and reports the
/// completion. The second PINGRESP must arrive.
#[test]
fn a_write_completion_releases_the_frame_limit() {
    with_runtime(128, |runtime, _| {
        let (first, mut first_client) = connected(runtime, b"frames-first", SessionExpiry::Never);
        let (second, mut second_client) =
            connected(runtime, b"frames-second", SessionExpiry::Never);
        until(runtime, |r| r.frames.is_empty());
        runtime.limits.frames = 1;
        let output = runtime.peers[&first].io.wire_pause();
        output.hold_output(true);
        runtime.packet(first, 0xc0, Vec::new()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while runtime.frames.len() != 1 {
            assert!(Instant::now() < deadline, "{}", runtime.rest_report());
            super::business_room::round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.packet(second, 0xc0, Vec::new()).unwrap();
        let mut seen = Vec::new();
        released_from_a_wait(
            runtime,
            "frame limit",
            QUIET,
            |r| r.frames.len() == 1 && r.peers.contains_key(&second),
            move |release| {
                release.released();
                output.hold_output(false);
            },
            |_| arrived(&mut second_client, &mut seen, 0xd0, 1),
        );
        assert!(!super::page_admission::received(&mut first_client).is_empty());
    });
}

/// A take-over: the incumbent is told DISCONNECT 0x8E and closes once that
/// is flushed, and the new connection's session open waits for that close.
/// The incumbent's output is held, so that its flush does not complete;
/// returns the incumbent, its output's handle and client, and the new
/// connection with its client, the open waiting.
fn takeover_with_a_held_flush(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
) -> (
    ConnectionGeneration,
    crate::net::WirePause,
    TcpStream,
    ConnectionGeneration,
    TcpStream,
) {
    let (incumbent, incumbent_client) = connected(runtime, client_id, SessionExpiry::Never);
    until(runtime, |r| !r.peers[&incumbent].io.has_pending_written());
    let output = runtime.peers[&incumbent].io.wire_pause();
    output.hold_output(true);
    let (successor, successor_client) = peer(runtime);
    let connect = codec::Connect {
        keep_alive: 0,
        ..connect_packet(client_id)
    };
    runtime.connect(successor, connect).unwrap();
    assert!(
        runtime.peers[&incumbent].closing().is_some()
            && runtime
                .will_connects
                .get(&successor)
                .is_some_and(|pending| !pending.awaiting),
        "the open does not wait for the incumbent"
    );
    (
        incumbent,
        output,
        incumbent_client,
        successor,
        successor_client,
    )
}

/// Whether the successor's session open has gone on: the incumbent has
/// left and the successor's Will barrier, the first step of its open, is
/// with the writer or answered. This is the coordinator's own step after
/// the close; what follows waits for the store.
fn open_went_on(
    runtime: &Runtime<'_>,
    incumbent: ConnectionGeneration,
    successor: ConnectionGeneration,
) -> bool {
    !runtime.peers.contains_key(&incumbent)
        && runtime.peers.contains_key(&successor)
        && runtime
            .will_connects
            .get(&successor)
            .is_none_or(|pending| pending.awaiting)
}

/// The cause the journal gives for the close of `generation`, if it was
/// closed.
fn close_cause(directory: &Path, generation: ConnectionGeneration) -> Option<String> {
    std::fs::read_to_string(directory.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| {
            event["kind"] == "connection_closed"
                && event["connection"] == generation.get().to_string()
        })
        .map(|event| {
            event["details"]["code"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
}

/// The end of the successor's open, once it has gone on: its CONNACK. The
/// store's answers come from the writer, which the test does not control:
/// a writer that has not answered by the successor's CONNECT deadline
/// (3 s from its acceptance, of which the close took up to 2 s) closes it
/// silently at that deadline (record 0071), which the case accepts as the
/// only other end, at that instant.
fn successor_ends(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    successor: ConnectionGeneration,
    client: &mut TcpStream,
) {
    let accepted = runtime.peers[&successor].created_instant(runtime.started);
    let mut seen = Vec::new();
    let (ended, end) = super::page_admission::served(runtime, PATIENCE, |r| {
        arrived(client, &mut seen, 0x20, 1) || !r.peers.contains_key(&successor)
    });
    assert!(
        ended,
        "the successor's open did not end ({end:?}); {}",
        runtime.rest_report()
    );
    if !seen.contains(&0x20) {
        let cause = close_cause(directory, successor);
        assert_eq!(
            cause.as_deref(),
            Some("connect_deadline"),
            "the successor was closed without its CONNACK"
        );
        assert!(
            accepted.elapsed() > CONNECT_DEADLINE,
            "closed for its CONNECT deadline before it"
        );
    }
}

/// The closing peer's flush. The incumbent of a take-over flushes its
/// DISCONNECT 0x8E, which its held output does not write; the successor's
/// session open waits for its close. The release: the incumbent's output
/// is written. The successor's open must go on, well before the close's
/// fallback.
#[test]
fn the_closing_peers_flush_releases_its_successors_open() {
    with_runtime(128, |runtime, directory| {
        let (incumbent, output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"flush-takeover");
        let started = Instant::now();
        // The close's fallback bounds the wait: the release comes well
        // before it.
        released_from_a_wait(
            runtime,
            "closing flush",
            CLOSE_FLUSH_FALLBACK / 2,
            |r| r.peers.contains_key(&incumbent),
            move |release| {
                release.released();
                output.hold_output(false);
            },
            |r| open_went_on(r, incumbent, successor),
        );
        assert!(
            started.elapsed() < CLOSE_FLUSH_FALLBACK,
            "released by the fallback, {:?} after the take-over",
            started.elapsed()
        );
        successor_ends(runtime, directory, successor, &mut successor_client);
    });
}

/// The closing peer's fallback timer. The same take-over, its output held
/// for good: the close's 2 s fallback ends it. The coordinator's waits
/// meanwhile end at that instant, not at a tick, and the successor's open
/// goes on at once after it.
#[test]
fn the_closing_peers_fallback_releases_its_successors_open() {
    with_runtime(128, |runtime, directory| {
        let _untick = Untick::on();
        let (incumbent, _output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"fallback-takeover");
        let since = runtime.peers[&incumbent].closing().expect("closing").1;
        let mut waits = 0;
        let deadline = since + CLOSE_FLUSH_FALLBACK * 3;
        loop {
            let now = Instant::now();
            assert!(
                now < deadline,
                "the incumbent did not end; {}",
                runtime.rest_report()
            );
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            if open_went_on(runtime, incumbent, successor) {
                break;
            }
            let idle = runtime.progress == before;
            if let Some(until) = runtime.after_pass(idle, true, now).wait_until() {
                waits += 1;
                runtime
                    .wake
                    .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
            }
        }
        let late = since.elapsed().saturating_sub(CLOSE_FLUSH_FALLBACK);
        assert!(
            since.elapsed() > CLOSE_FLUSH_FALLBACK && late < Duration::from_millis(500),
            "the open went on {:?} after the incumbent's close began",
            since.elapsed()
        );
        // A tick would have made about a hundred waits in two seconds.
        assert!(waits < 30, "{waits} waits before the fallback");
        successor_ends(runtime, directory, successor, &mut successor_client);
    });
}

/// What the successor of a take-over is left when the store is slow: the
/// incumbent's close takes its 2 s fallback, and the store, held from then
/// on, does not answer the open's first step. The successor is closed
/// silently at its CONNECT deadline, 3 s from its acceptance, not before
/// and not later: no CONNACK, the cause `connect_deadline`.
#[test]
fn a_successor_the_store_does_not_answer_ends_at_its_connect_deadline() {
    with_runtime(128, |runtime, directory| {
        let _untick = Untick::on();
        let (incumbent, _output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"slow-takeover");
        let accepted = runtime.peers[&successor].created_instant(runtime.started);
        let (tx, held) = crate::wake::signalled_with_space(
            crate::writer::CONTROL_QUEUE,
            &crate::wake::Wake::new(),
            &runtime.wake,
        );
        let writer = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, tx);
        let (ended, end) =
            super::page_admission::served(runtime, PATIENCE, |r| !r.peers.contains_key(&successor));
        let closed = accepted.elapsed();
        assert!(
            ended,
            "the successor stays ({end:?}); {}",
            runtime.rest_report()
        );
        assert!(!runtime.peers.contains_key(&incumbent));
        assert!(
            held.ready_to_receive(),
            "the open's first step did not reach the writer"
        );
        assert_eq!(
            close_cause(directory, successor).as_deref(),
            Some("connect_deadline")
        );
        assert!(
            closed > CONNECT_DEADLINE && closed < CONNECT_DEADLINE + Duration::from_millis(500),
            "closed {closed:?} after its acceptance"
        );
        assert!(super::page_admission::received(&mut successor_client).is_empty());
        while let Ok(request) = held.try_recv() {
            let _ = writer.try_send(request);
        }
        runtime.writer.threaded_mut().control_sender = writer;
    });
}
