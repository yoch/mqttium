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

/// A connection whose CONNECT is the subject of its case, accepted at the
/// product's instant: the CONNECT deadline it meets is the product's own.
fn peer(runtime: &mut Runtime<'_>) -> (ConnectionGeneration, TcpStream) {
    super::accepted_peer(runtime)
}

/// The 20 ms tick removed, the message-expiry sweeps skipped while the store
/// holds no expiring message, and each sleep whole until the next deadline, for
/// this thread until dropped.
pub(super) struct Untick(bool, bool, bool);

impl Untick {
    pub(super) fn on() -> Self {
        Self(
            UNCAPPED_IDLE.with(|uncapped| uncapped.replace(true)),
            SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)),
            crate::gaps::WHOLE_SLEEPS.with(|whole| whole.replace(true)),
        )
    }
}

impl Drop for Untick {
    fn drop(&mut self) {
        UNCAPPED_IDLE.with(|uncapped| uncapped.set(self.0));
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.1));
        crate::gaps::WHOLE_SLEEPS.with(|whole| whole.set(self.2));
    }
}

/// A client connected with no Keep Alive, whose session outlives its
/// connection unless `expiry` says otherwise: part of a case's set-up, its
/// CONNECT waits for the store as long as the test does.
pub(super) fn connected(
    runtime: &mut Runtime<'_>,
    client_id: &[u8],
    expiry: SessionExpiry,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, mut client) = super::peer(runtime);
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

/// A call site of `Wake::wake` (through `#[track_caller]`), as a file
/// suffix and a line: the line of `call` inside `context`, which occurs
/// once in `source`, the text of `file`.
pub(super) fn wake_site(
    file: &'static str,
    source: &str,
    context: &str,
    call: &str,
) -> (&'static str, u32) {
    assert_eq!(source.matches(context).count(), 1, "{file}: {context}");
    let at = source.find(context).unwrap() + context.find(call).unwrap();
    let line = u32::try_from(source[..at].matches('\n').count() + 1).unwrap();
    (file, line)
}

/// The writer's call that announces the answers it moved into an
/// owner's reply lanes. Its `WakeSet` names the effects of the answers that
/// flush transferred: a case crediting it names the answer it waits for
/// (`Release::answered_by`).
pub(super) fn answer_flush() -> (&'static str, u32) {
    wake_site(
        "src/writer/turns.rs",
        include_str!("../writer/turns.rs"),
        "            if woke {\n                #[cfg(test)]\n                crate::wake::announce_answers_for_test(answers);\n                lane.wake.wake();\n            }\n            if !lane.pending_control.is_empty()",
        "lane.wake.wake();",
    )
}

/// A lane's announcement of the space a receiver freed for a refused
/// sender (`LaneReceiver::try_recv`).
pub(super) fn lane_space() -> (&'static str, u32) {
    wake_site(
        "src/wake.rs",
        include_str!("../wake.rs"),
        "            self.shared.space_freed(owed);\n            Ok(value)",
        "self.shared.space_freed(owed);",
    )
}

/// A transport's announcement of the write receipts it published.
pub(super) fn write_completion() -> (&'static str, u32) {
    wake_site(
        "src/net/lanes.rs",
        include_str!("../net/lanes.rs"),
        "            if pushed_written || pushed_progress {\n                moved = true;\n                if let Some(st) = stalled.as_mut() {\n                    st.stalled_since = None;\n                }\n                #[cfg(test)]\n                self.probes.changed.notify_one();\n                if wakes {\n                    self.mark_active();",
        "self.mark_active();",
    )
}

/// Whether `set` was made at `site`.
fn made_at(set: &crate::wake::WakeSet, site: (&'static str, u32)) -> bool {
    set.site.file().ends_with(site.0) && set.site.line() == site.1
}

/// One served round of the coordinator, its deadlines due at `now`: the
/// set-up of a case, before the coordinator is served with its waits.
pub(super) fn round(runtime: &mut Runtime<'_>, now: Instant) {
    runtime.writer_results().unwrap();
    runtime.connections().unwrap();
    runtime.due_deadlines_at(now).unwrap();
    runtime.drain_inputs().unwrap();
    runtime.dispatch().unwrap();
}

/// What the releasing thread tells the coordinator's test: when it
/// released the producer, and when the test is over.
#[derive(Clone, Default)]
pub(super) struct Release {
    at: Arc<std::sync::Mutex<Option<Instant>>>,
    over: Arc<AtomicBool>,
    credited: Arc<AtomicBool>,
    answer: Arc<std::sync::Mutex<Option<EffectId>>>,
}

impl Release {
    pub(super) fn released(&self) {
        *self.at.lock().unwrap() = Some(Instant::now());
    }

    fn at(&self) -> Option<Instant> {
        *self.at.lock().unwrap()
    }

    pub(super) fn over(&self) -> bool {
        self.over.load(Ordering::SeqCst)
    }

    /// Names the answer whose flush alone is credited, before the release:
    /// the producer's call counts only when the flush it announces
    /// transferred the answer of `effect`.
    pub(super) fn answered_by(&self, effect: EffectId) {
        *self.answer.lock().unwrap() = Some(effect);
    }

    fn answer(&self) -> Option<EffectId> {
        *self.answer.lock().unwrap()
    }

    /// Whether the coordinator's `Wake` was set by the producer's own call
    /// since the release.
    pub(super) fn credited(&self) -> bool {
        self.credited.load(Ordering::SeqCst)
    }
}

/// How far the instant of the wait the case starts from must be, at
/// least: no instant but a signal ends it that soon after the release.
pub(super) const QUIET: Duration = Duration::from_secs(2);

/// The case: serves the coordinator until a pass ends in a wait with
/// `standing` true and no time bound within `quiet`; starts
/// `release` on another thread, which records the release
/// (`Release::released`) before it releases the producer, since the
/// coordinator may run as soon as the producer is released, and may go on
/// serving it until the case is over;
/// requires every wait of the coordinator after the release, until the
/// refusal is gone, to end by a signal on its `Wake`: before the instant
/// the wait named, and within `PATIENCE`, the bound of a positive event on
/// a loaded machine; requires the producer's own call (`producer`, a
/// coalesced one included) among the sets of that `Wake` since the
/// release, any other signal crediting nothing; for the writer's flush
/// (`answer_flush`), a call whose flush transferred the answer `release`
/// named (`Release::answered_by`), another flush's crediting nothing; then
/// serves it, with its waits, until `done`, with the same patience.
pub(super) fn released_from_a_wait(
    runtime: &mut Runtime<'_>,
    what: &str,
    quiet: Duration,
    producer: (&'static str, u32),
    standing: impl Fn(&Runtime<'_>) -> bool,
    release: impl FnOnce(Release) + Send + 'static,
    mut done: impl FnMut(&mut Runtime<'_>) -> bool,
) {
    let _untick = Untick::on();
    // The waits of the first passes may end at instants of their own (a
    // maintenance owed after a step): the case starts from a wait that
    // nothing but a signal ends within `quiet`.
    let deadline = Instant::now() + PATIENCE;
    let mut last = None;
    let until = loop {
        let now = Instant::now();
        assert!(
            now < deadline,
            "{what}: no wait with the refusal standing and no near instant; last {last:?}; Will discovery owed {}, {:?} since its scan, {:?} since the message-expiry scan; {}",
            runtime.owner.will_discovery_owed(),
            runtime.last_will_scan.elapsed(),
            runtime.message_sweep.last.elapsed(),
            runtime.rest_report()
        );
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        let idle = runtime.progress == before;
        let end = super::page_admission::pass_end(runtime, idle, now);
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
        let wake = runtime.wake.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            let _ = wake.take_sets_for_test();
            release(signal);
        })
    };
    let asleep = Instant::now() + PATIENCE;
    let mut until = until;
    // The sets of the coordinator's `Wake` since the release, the releasing
    // thread having discarded the older ones; whether one is the
    // producer's own call is published to it (`Release::credited`).
    let mut sets = Vec::new();
    let credited = signal.credited.clone();
    let wake = runtime.wake.clone();
    let flush = producer == answer_flush();
    let named = signal.clone();
    let take_sets = |sets: &mut Vec<crate::wake::WakeSet>| {
        sets.extend(wake.take_sets_for_test());
        let answer = named.answer();
        let found = sets.iter().any(|set| {
            made_at(set, producer)
                && (!flush || answer.is_some_and(|answer| set.answers.contains(&answer)))
        });
        if found {
            credited.store(true, Ordering::SeqCst);
        }
        found
    };
    loop {
        let bound = until.map_or(asleep, |until| until.min(asleep));
        let signalled = runtime.wake.wait_until(Some(bound));
        let now = Instant::now();
        // A return observed at or after the release must be a signal, and
        // before the instant the wait named. A release recorded after
        // `now` was sampled leaves this return before it.
        let after = signal.at().is_some_and(|released| released <= now);
        if after {
            take_sets(&mut sets);
            assert!(
                signalled && now < asleep && until.is_none_or(|until| now < until),
                "{what}: a wait after the release ended without a signal (signalled {signalled}, its wait named {until:?}); {}",
                runtime.rest_report()
            );
        } else {
            assert!(now < asleep, "{what}: the releasing thread did not release");
        }
        // The passes up to the next wait. Until the refusal is gone, every
        // wait after the release must again end by a signal: a signal that
        // came before the producer's release leaves it standing.
        let next = loop {
            if after {
                take_sets(&mut sets);
            }
            let now = Instant::now();
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            let idle = runtime.progress == before;
            let end = super::page_admission::pass_end(runtime, idle, now);
            if !standing(runtime) {
                break None;
            }
            if let Some(until) = end.wait_until() {
                break Some(until);
            }
        };
        match next {
            None => {
                assert!(after, "{what}: released before the release");
                // The producer's own call may follow the publication the
                // pass read: it is awaited, within the patience.
                while !take_sets(&mut sets) {
                    assert!(
                        Instant::now() < asleep,
                        "{what}: the refusal was released without the producer's own wake ({}:{}, announcing {:?}); the sets since the release: {:?}",
                        producer.0,
                        producer.1,
                        signal.answer(),
                        sets.iter().map(ToString::to_string).collect::<Vec<_>>()
                    );
                    thread::sleep(Duration::from_millis(1));
                }
                break;
            }
            Some(next) => until = next,
        }
    }
    let (completed, end) = super::page_admission::served(runtime, PATIENCE, |r| done(r));
    signal.over.store(true, Ordering::SeqCst);
    releaser.join().unwrap();
    assert!(
        completed,
        "{what}: the operation behind the refusal did not complete ({end:?}); outbox {:?}; deferred retries {}; {}",
        runtime
            .owner
            .outbox()
            .pending()
            .map(|effect| effect.effect().clone())
            .collect::<Vec<_>>(),
        runtime.deferred_inputs.retries(),
        runtime.rest_report()
    );
}

/// Whether `client` has received `count` frames of `kind` in all, its
/// frames so far added to `seen`.
pub(super) fn arrived(client: &mut TcpStream, seen: &mut Vec<u8>, kind: u8, count: usize) -> bool {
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
        let first = lane.try_recv().expect("the lane holds the first request");
        let limit = Instant::now() + PATIENCE;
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
                .packet(publisher, 0x33, vec![0, 1, b'l', 0, id, 0, b'v'])
                .unwrap();
        }
        let mut frames = Vec::new();
        released_from_a_wait(
            runtime,
            "business channel",
            QUIET,
            lane_space(),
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
            lane_space(),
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
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.packet(second, 0xc0, Vec::new()).unwrap();
        let mut seen = Vec::new();
        released_from_a_wait(
            runtime,
            "frame limit",
            QUIET,
            write_completion(),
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
                .get(successor)
                .is_some_and(|pending| !pending.is_asked()),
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
            .get(successor)
            .is_none_or(|pending| pending.is_asked())
}

/// The cause the journal gives for the close of `generation`, if it was
/// closed.
fn close_cause(directory: &Path, generation: ConnectionGeneration) -> Option<String> {
    super::journal_file_text(directory.join("events.jsonl"))
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| {
            event["kind"] == "connection_closed"
                && event["connection"].as_str() == Some(generation.get().to_string().as_str())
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
/// (3 s from the take of its CONNECT, of which the close took up to 2 s) closes it
/// silently at that deadline (record 0071), which the case accepts as the
/// only other end, at that instant.
fn successor_ends(
    runtime: &mut Runtime<'_>,
    directory: &Path,
    successor: ConnectionGeneration,
    client: &mut TcpStream,
) {
    let taken = runtime.peers[&successor].connect_since(runtime.started);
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
            taken.elapsed() > CONNECT_DEADLINE,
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
            write_completion(),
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
/// meanwhile end at that instant, not at a tick: one runs out there with
/// no signal, the incumbent's output still held; and the successor's open
/// goes on at once after it.
#[test]
fn the_closing_peers_fallback_releases_its_successors_open() {
    with_runtime(128, |runtime, directory| {
        let _untick = Untick::on();
        let (incumbent, _output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"fallback-takeover");
        let since = runtime.peers[&incumbent].closing().expect("closing").1;
        // The close's fallback instant (strict: one nanosecond after).
        let fires = since + CLOSE_FLUSH_FALLBACK + Duration::from_nanos(1);
        // The incumbent is closing, its DISCONNECT still in its held output.
        let held = |r: &Runtime<'_>| {
            r.peers.get(&incumbent).is_some_and(|peer| {
                peer.closing().is_some() && peer.io.queued_first_bytes().contains(&0xe0)
            })
        };
        let (mut waits, mut ran_out_at_fire, mut seen) = (0, false, Vec::new());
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
                let held_now = held(runtime);
                let signalled = runtime
                    .wake
                    .wait_until(Some(until.map_or(deadline, |until| until.min(deadline))));
                ran_out_at_fire |= held_now && until == Some(fires) && !signalled;
                seen.push((
                    until.map(|until| until.saturating_duration_since(since)),
                    held_now,
                    signalled,
                ));
            }
        }
        let late = since.elapsed().saturating_sub(CLOSE_FLUSH_FALLBACK);
        assert!(
            since.elapsed() > CLOSE_FLUSH_FALLBACK && late < Duration::from_millis(500),
            "the open went on {:?} after the incumbent's close began",
            since.elapsed()
        );
        assert!(
            ran_out_at_fire,
            "no wait with the output held ran out at the fallback's instant \
             (bound after the close began, output held, signalled): {seen:?}"
        );
        // A tick would have made about a hundred waits in two seconds.
        assert!(waits < 30, "{waits} waits before the fallback");
        successor_ends(runtime, directory, successor, &mut successor_client);
    });
}

/// What the successor of a take-over is left when the store is slow: the
/// incumbent's close takes its 2 s fallback, and the store, held from then
/// on, does not answer the open's first step. The successor is closed
/// silently at its CONNECT deadline, its 3 s budget extended once by that
/// fallback since its takeover began: 5 s from the take of its CONNECT, not
/// before and not later: no CONNACK, the cause `connect_deadline`.
#[test]
fn a_successor_the_store_does_not_answer_ends_at_its_connect_deadline() {
    with_runtime(128, |runtime, directory| {
        let _untick = Untick::on();
        let (incumbent, _output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"slow-takeover");
        let taken = runtime.peers[&successor].connect_since(runtime.started);
        let (tx, held) = crate::wake::signalled_with_space(
            crate::writer::CONTROL_QUEUE,
            &crate::wake::Wake::new(),
            &runtime.wake,
        );
        let writer = std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, tx);
        let (ended, end) =
            super::page_admission::served(runtime, PATIENCE, |r| !r.peers.contains_key(&successor));
        let closed = taken.elapsed();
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
            closed > CONNECT_DEADLINE + CLOSE_FLUSH_FALLBACK
                && closed < CONNECT_DEADLINE + CLOSE_FLUSH_FALLBACK + Duration::from_millis(500),
            "closed {closed:?} after the take of its CONNECT"
        );
        assert!(super::page_admission::received(&mut successor_client).is_empty());
        while let Ok(request) = held.try_recv() {
            let _ = writer.try_send(request);
        }
        runtime.writer.threaded_mut().control_sender = writer;
    });
}

/// The writer answering a route operation. A publisher's QoS 1 admission
/// touches the routes; the test withholds it from the writer in the
/// business lane, where the coordinator has submitted it. A session that
/// ends with its connection (expiry on disconnect) is closed meanwhile:
/// its close conflicts with a route operation in flight and is refused,
/// standing in the box. The release: the withheld requests go to the
/// writer, whose answer to the admission ends the route operation; the
/// writer's announcement of a flush that transferred that answer must be
/// seen (`answer_flush`, the admission's `Persist` named). The close must
/// then complete (the session is gone) and the PUBACK arrive.
#[test]
fn the_writer_answering_a_route_operation_releases_a_session_close() {
    with_runtime(128, |runtime, _| {
        let (publisher, mut publisher_client) =
            connected(runtime, b"route-publisher", SessionExpiry::Never);
        let (leaving, _leaving_client) =
            connected(runtime, b"route-leaving", SessionExpiry::OnDisconnect);
        // Its end changes the routes: it waits for the admission.
        runtime
            .packet(leaving, 0x82, vec![0, 1, 0, 0, 1, b'o', 1])
            .unwrap();
        until(runtime, |r| {
            r.frames.is_empty() && r.lifecycle_inflight.is_empty() && r.inflight.is_empty()
        });
        let requests = crate::wake::Wake::new();
        let ((held, lane), _control) =
            crate::writer::owner_request_lanes(crate::writer::QUEUE, 1, &requests, &runtime.wake);
        let original = std::mem::replace(&mut runtime.writer.threaded_mut().sender, held);
        runtime
            .packet(publisher, 0x33, vec![0, 1, b'r', 0, 1, 0, b'v'])
            .unwrap();
        let deadline = Instant::now() + PATIENCE;
        while !lane.ready_to_receive() {
            assert!(Instant::now() < deadline, "the admission was not submitted");
            round(runtime, Instant::now());
            thread::sleep(Duration::from_millis(1));
        }
        runtime.close(leaving, "test_lost").unwrap();
        let ending = |r: &Runtime<'_>| {
            r.owner.outbox().pending().any(|effect| {
                matches!(effect.effect(), Effect::Persist { command }
                    if matches!(command.recipe.get(), Recipe::SessionLifecycle(_)))
            })
        };
        let writer = original.clone();
        let mut seen = Vec::new();
        released_from_a_wait(
            runtime,
            "route operation",
            QUIET,
            answer_flush(),
            ending,
            move |release| {
                // The admission's `Persist`, the first request the lane
                // holds that the writer answers, names the credited flush.
                let mut queued = Vec::new();
                while let Ok(request) = lane.try_recv() {
                    queued.push(request);
                }
                let admission = queued.iter().find_map(|request| match request {
                    crate::writer::Request::Effect(effect)
                        if matches!(effect.effect(), Effect::Persist { .. }) =>
                    {
                        Some(effect.id())
                    }
                    _ => None,
                });
                release.answered_by(admission.expect("the admission's Persist is withheld"));
                release.released();
                for mut request in queued {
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
                }
                while !release.over() {
                    while let Ok(mut request) = lane.try_recv() {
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
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            },
            |r| {
                !r.sessions.contains_key(&b"route-leaving"[..])
                    && arrived(&mut publisher_client, &mut seen, 0x40, 1)
            },
        );
        runtime.writer.threaded_mut().sender = original;
    });
}

/// The writer's control lane, replaced by one a thread forwards to the
/// writer, except the lifecycle requests (the session opens' `Persist`)
/// while `hold` is set: those wait unanswered until it is cleared.
struct HeldLifecycle {
    original: crate::wake::Signalled<ControlRequest>,
    hold: Arc<AtomicBool>,
    over: Arc<AtomicBool>,
    forwarder: Option<thread::JoinHandle<()>>,
}

impl HeldLifecycle {
    fn on(runtime: &mut Runtime<'_>) -> Self {
        let requests = crate::wake::Wake::new();
        let (_business, (lane_tx, lane)) = crate::writer::owner_request_lanes(
            1,
            crate::writer::CONTROL_QUEUE,
            &requests,
            &runtime.wake,
        );
        let original =
            std::mem::replace(&mut runtime.writer.threaded_mut().control_sender, lane_tx);
        let (hold, over) = (
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(false)),
        );
        let forwarder = {
            let (writer, hold, over) = (original.clone(), hold.clone(), over.clone());
            thread::spawn(move || {
                let mut held = Vec::new();
                while !over.load(Ordering::SeqCst) {
                    while let Ok(request) = lane.try_recv() {
                        if matches!(request, ControlRequest::Lifecycle(..)) {
                            held.push(request);
                        } else {
                            let _ = writer.try_send(request);
                        }
                    }
                    if !hold.load(Ordering::SeqCst) {
                        for request in held.drain(..) {
                            let _ = writer.try_send(request);
                        }
                    }
                    thread::sleep(Duration::from_millis(1));
                }
            })
        };
        Self {
            original,
            hold,
            over,
            forwarder: Some(forwarder),
        }
    }

    fn release(&self) {
        self.hold.store(false, Ordering::SeqCst);
    }

    fn restore(mut self, runtime: &mut Runtime<'_>) {
        self.release();
        thread::sleep(Duration::from_millis(20));
        self.over.store(true, Ordering::SeqCst);
        if let Some(forwarder) = self.forwarder.take() {
            forwarder.join().unwrap();
        }
        runtime.writer.threaded_mut().control_sender = self.original.clone();
    }
}

/// A timer firing. A session open arms its resolution deadline
/// (`OPEN_RESOLUTION_DELAY`, 1 s) and the coordinator's timers are
/// limited to one. The first client's open, its answer withheld, keeps
/// that place; the second client's open finds its own deadline refused,
/// standing at the head of the box. Without the periodic pass, a wait
/// with that refusal standing ends at the first deadline's instant with
/// no signal, and its firing must let the refused deadline be armed soon
/// after. Then the withheld answers go and both clients get their
/// CONNACK.
#[test]
fn a_timer_firing_releases_the_timer_limit() {
    with_runtime(128, |runtime, _| {
        let _untick = Untick::on();
        runtime.limits.timers = 1;
        let lifecycle = HeldLifecycle::on(runtime);
        let mut clients = Vec::new();
        let mut first = None;
        let deadline = Instant::now() + Duration::from_secs(5);
        for client_id in [&b"timer-first"[..], b"timer-second"] {
            let (generation, client) = peer(runtime);
            let connect = codec::Connect {
                keep_alive: 0,
                ..connect_packet(client_id)
            };
            runtime.connect(generation, connect).unwrap();
            clients.push((client, Vec::new()));
            if first.is_none() {
                while runtime.timers.is_empty() {
                    assert!(
                        Instant::now() < deadline,
                        "the first open armed no deadline"
                    );
                    round(runtime, Instant::now());
                    thread::sleep(Duration::from_millis(1));
                }
                first = runtime.timers.iter().next();
            }
        }
        let (token, fires) = first.unwrap();
        let standing = |r: &Runtime<'_>| {
            r.timers.len() == 1
                && r.timers.contains_key(&token)
                && r.owner
                    .outbox()
                    .pending()
                    .any(|effect| matches!(effect.effect(), Effect::ArmDeadline { .. }))
        };
        let armed = |r: &Runtime<'_>| r.timers.keys().any(|other| other != token);
        let (mut waits, mut stood, mut ran_out_at_fire) = (0, false, false);
        while !armed(runtime) {
            let now = Instant::now();
            assert!(
                now < fires + Duration::from_secs(2),
                "the refused deadline was not armed; {}",
                runtime.rest_report()
            );
            let before = runtime.progress;
            runtime.turn_at(now).unwrap();
            if armed(runtime) {
                break;
            }
            let idle = runtime.progress == before;
            if let Some(until) = runtime.after_pass(idle, true, now).wait_until() {
                waits += 1;
                let standing_now = standing(runtime);
                stood |= standing_now;
                let signalled = runtime
                    .wake
                    .wait_until(Some(until.unwrap_or(fires + Duration::from_secs(2))));
                ran_out_at_fire |= standing_now && until == Some(fires) && !signalled;
            }
        }
        let late = fires.elapsed();
        assert!(stood, "the second open's deadline was never refused");
        assert!(
            ran_out_at_fire,
            "no wait with the refusal standing ran out at the timer's instant"
        );
        assert!(
            late < Duration::from_millis(500),
            "armed {late:?} after the first deadline fired"
        );
        assert!(waits < 30, "{waits} waits");
        lifecycle.release();
        let (connected, end) = super::page_admission::served(runtime, PATIENCE, |_| {
            clients
                .iter_mut()
                .all(|(client, seen)| arrived(client, seen, 0x20, 1))
        });
        assert!(
            connected,
            "a CONNACK is missing ({end:?}); {}",
            runtime.rest_report()
        );
        lifecycle.restore(runtime);
    });
}

/// The broker's wait for a stalled incumbent is not charged to its
/// successor: with a CONNECT timeout of 1 s, shorter than the incumbent's
/// 2 s close-flush fallback, the successor of a takeover over an incumbent
/// whose output is held is still answered CONNACK 0 once the incumbent has
/// gone, inside its budget extended once by that fallback.
#[test]
fn a_successor_of_a_stalled_incumbent_is_answered_within_a_one_second_timeout() {
    with_runtime(128, |runtime, _| {
        let _untick = Untick::on();
        runtime.limits.settings.bounds.connect = Duration::from_secs(1);
        runtime.peer_deadlines.bounds.connect = Duration::from_secs(1);
        let (incumbent, _output, _incumbent_client, successor, mut successor_client) =
            takeover_with_a_held_flush(runtime, b"stalled-short-budget");
        let taken = runtime.peers[&successor].connect_since(runtime.started);
        let mut seen = Vec::new();
        let (answered, end) = super::page_admission::served(runtime, PATIENCE, |r| {
            arrived(&mut successor_client, &mut seen, 0x20, 1) || !r.peers.contains_key(&successor)
        });
        assert!(answered, "the successor's open did not end ({end:?})");
        assert!(
            seen.contains(&0x20) && runtime.peers.get(&successor).is_some_and(|p| p.connected),
            "the successor was not answered: {seen:?}"
        );
        assert!(
            !runtime.peers.contains_key(&incumbent),
            "the incumbent stays"
        );
        assert!(
            taken.elapsed() > CLOSE_FLUSH_FALLBACK,
            "answered before the incumbent's fallback"
        );
    });
}
