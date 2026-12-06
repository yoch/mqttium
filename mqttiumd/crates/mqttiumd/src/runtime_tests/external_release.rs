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
/// `release` on another thread, which releases the producer
/// (`Release::released`) and may go on serving it until the case is over;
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

/// The writer consuming its channel of business requests. The channel has
/// one place, taken by a publisher's first QoS 1 `Persist`, which the
/// writer does not read; the second one is refused for want of room and
/// stands at the head of the box. The release: the writer reads its
/// channel (the test forwards what the channel holds to it). Both PUBACKs
/// must arrive.
#[test]
fn the_writer_reading_its_channel_releases_a_full_channel() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut client) = connected(runtime, b"lane-publisher", SessionExpiry::Never);
        let requests = crate::wake::Wake::new();
        let (held, lane) = crate::wake::signalled_with_space(1, &requests, &runtime.wake.clone());
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        let writer = original.clone();
        for id in 1..=2u8 {
            runtime
                .packet(publisher, 0x32, vec![0, 1, b'l', 0, id, 0, b'v'])
                .unwrap();
        }
        let mut seen = Vec::new();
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
            move |release| {
                let mut released = false;
                while !release.over() {
                    while let Ok(request) = lane.try_recv() {
                        let mut request = request;
                        loop {
                            match writer.try_send(request) {
                                Ok(()) => break,
                                Err(TrySendError::Full(back)) => {
                                    request = back;
                                    thread::sleep(Duration::from_millis(1));
                                }
                                Err(TrySendError::Disconnected(_)) => return,
                            }
                        }
                        if !released {
                            released = true;
                            release.released();
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            },
            |_| arrived(&mut client, &mut seen, 0x40, 2),
        );
        runtime.writer.threaded_mut().sender = original;
    });
}

/// The writer consuming its control channel. The channel has one place,
/// taken by a first client's session open, which the writer does not
/// read; a second client's open is refused for want of room and stands
/// at the head of the box. The release: the writer reads its control
/// channel. Both CONNACKs must arrive.
#[test]
fn the_writer_reading_its_control_channel_releases_a_full_one() {
    with_runtime(128, |runtime, _| {
        let requests = crate::wake::Wake::new();
        let (held, lane) = crate::wake::signalled_with_space(1, &requests, &runtime.wake.clone());
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, held);
        let writer = original.clone();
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
            move |release| {
                let mut released = false;
                while !release.over() {
                    while let Ok(request) = lane.try_recv() {
                        let mut request = request;
                        loop {
                            match writer.try_send(request) {
                                Ok(()) => break,
                                Err(TrySendError::Full(back)) => {
                                    request = back;
                                    thread::sleep(Duration::from_millis(1));
                                }
                                Err(TrySendError::Disconnected(_)) => return,
                            }
                        }
                        if !released {
                            released = true;
                            release.released();
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            },
            |_| {
                clients
                    .iter_mut()
                    .all(|(client, seen)| arrived(client, seen, 0x20, 1))
            },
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
                output.hold_output(false);
                release.released();
            },
            |_| arrived(&mut second_client, &mut seen, 0xd0, 1),
        );
        assert!(!super::page_admission::received(&mut first_client).is_empty());
    });
}
