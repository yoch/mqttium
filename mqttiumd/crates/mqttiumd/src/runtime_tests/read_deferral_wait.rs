//! The waits of a deadline charged to the peer (Keep Alive, the CONNECT
//! deadline before the take) while it is deferred for the transport to
//! read what the peer sent. The deferral lasts at most the partial-packet
//! timeout from its first instant, and the coordinator judges the deadline
//! again during it at a bounded rate: the instant the deadline is armed at
//! after a deferral at `now` is later than `now` and never moves earlier,
//! so the wait the coordinator computes does not end at once. A peer whose
//! packet arrives during the deferral is served in the pass its lane's
//! signal causes, and a peer that sent a byte and stopped is closed at its
//! deadline.
//!
//! The run is served as the served loop serves it, with no periodic pass,
//! on a frozen clock that each wait moves to the instant it ends at: the
//! transport, held between its read and its record of the packet, raises
//! no signal. It runs on a reactor of the test's own: holding it holds no
//! other test's connection.
use super::peer_deadlines::Uncapped;
use super::*;
use crate::mono::Frozen;
use crate::net::reactor::Reactors;

/// The passes a served run may make over a simulated second while one
/// deadline is deferred: one per 20 ms of the deferral, and a few for the
/// run's other deadlines.
const PASSES_PER_SECOND: usize = 1000 / 20 + 20;
/// The passes after which a served run stops at the same instant: the
/// wait it computes would end at once for ever.
const CAP: usize = 2_000;

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.closing().is_some() || peer.retire_code().is_some())
        || runtime.closing_generations.contains_key(&generation)
}

/// The earliest entry the deadline index holds for `generation` and
/// `kind`.
fn armed(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
    kind: PeerDeadline,
) -> Option<Instant> {
    runtime
        .peer_deadlines
        .entries(runtime.started)
        .filter(|&(_, g, k)| g == generation && k == kind)
        .map(|(at, ..)| at)
        .min()
}

/// The product's decision on an empty message-expiry sweep (skipped) for
/// as long as it lives, the previous one restored on return or on unwind.
/// A sweep kept by the tests' default is a store round trip every 100 ms
/// whose answer costs one more pass, and its next sweep is counted from
/// the pass that reads the answer: one deferral step later when the
/// answer arrives after the next pass, at once when it arrives before.
/// Which comes first is a race in real time between the writer and the
/// coordinator, so the passes a simulated second holds would depend on
/// the machine's load.
pub(super) struct SkipsEmptySweeps(bool);

impl SkipsEmptySweeps {
    pub(super) fn on() -> Self {
        Self(SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.replace(true)))
    }
}

impl Drop for SkipsEmptySweeps {
    fn drop(&mut self) {
        SKIPS_EMPTY_SWEEPS_IN_TESTS.with(|skips| skips.set(self.0));
    }
}

/// Serves the run on `clock` until it reaches `until`, or for `CAP`
/// passes at most: each pass ends in another pass, or in the wait it
/// computes, to whose instant the clock moves. `each` runs after every
/// pass with its instant. Empty message-expiry sweeps are skipped as in
/// the product (`SkipsEmptySweeps`): the passes counted are those of the
/// run's deadlines on the frozen clock. The instants of the passes.
fn served_passes(
    runtime: &mut Runtime<'_>,
    clock: &Frozen,
    until: Instant,
    mut each: impl FnMut(&Runtime<'_>, Instant),
) -> Vec<Instant> {
    let _uncapped = Uncapped::on();
    let _skips = SkipsEmptySweeps::on();
    let mut passes = Vec::new();
    while clock.now() < until && passes.len() < CAP {
        let now = clock.now();
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        passes.push(now);
        let end = runtime.end_pass(runtime.progress == before, true, now);
        each(runtime, now);
        if let Some(wait) = end.wait_until() {
            let at = wait.map_or(until, |at| at.min(until));
            if at > now {
                clock.advance(at - now);
            }
        }
    }
    passes
}

/// The largest number of passes in one second of the run, counted from
/// its first pass.
fn most_per_second(passes: &[Instant]) -> usize {
    let Some(&first) = passes.first() else {
        return 0;
    };
    let mut seconds: BTreeMap<u64, usize> = BTreeMap::new();
    for &at in passes {
        *seconds.entry((at - first).as_secs()).or_default() += 1;
    }
    seconds.into_values().max().unwrap_or(0)
}

/// After every pass that left the connection open, its deadline of `kind`
/// is armed later than the pass, and never earlier than after the pass
/// before (the index's entry is a lower bound the coordinator's wait
/// ends at). The first pass that breaks it, recorded.
struct ArmedLater {
    generation: ConnectionGeneration,
    kind: PeerDeadline,
    last: Option<Instant>,
    broken: Option<String>,
}

impl ArmedLater {
    fn new(generation: ConnectionGeneration, kind: PeerDeadline) -> Self {
        Self {
            generation,
            kind,
            last: None,
            broken: None,
        }
    }

    fn check(&mut self, runtime: &Runtime<'_>, now: Instant) {
        if self.broken.is_some() || ended(runtime, self.generation) {
            return;
        }
        let kind = self.kind;
        let at = armed(runtime, self.generation, kind);
        if !at.is_some_and(|at| at > now) {
            self.broken = Some(format!(
                "{kind:?} is armed at now - {:?} after a pass that deferred it",
                at.map(|at| now.saturating_duration_since(at))
            ));
        } else if !self.last.is_none_or(|last| at.is_some_and(|at| at >= last)) {
            self.broken = Some(format!("{kind:?} armed earlier than after the pass before"));
        }
        self.last = at;
    }

    #[track_caller]
    fn holds(self) {
        assert_eq!(self.broken, None);
    }
}

/// Moves the transport of `generation` to `pool`, a reactor of the
/// test's own, on a new connection the test made: the client's end.
fn on_own_reactor(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    pool: &Reactors,
) -> TcpStream {
    let (client, socket) = test_connection();
    moved_to(runtime, generation, pool, socket);
    client
}

/// The connection of `generation` has a transport on `pool`, for `socket`.
fn moved_to(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    pool: &Reactors,
    socket: TcpStream,
) {
    let io = net::spawn_with_ready_on(
        pool,
        socket,
        runtime.clock.clone(),
        runtime.wake.clone(),
        (runtime.ready_peers.clone(), generation.get()),
        runtime.system_clock,
    )
    .unwrap();
    let previous = std::mem::replace(&mut runtime.peers.get_mut(&generation).unwrap().io, io);
    previous.close();
    runtime.retiring.push(previous);
}

/// `accepted_peer`, its transport on `pool`.
fn accepted_peer_on(
    runtime: &mut Runtime<'_>,
    pool: &Reactors,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, _) = accepted_peer(runtime);
    (generation, on_own_reactor(runtime, generation, pool))
}

/// The Keep Alive of the connections of these cases, in seconds: long
/// enough that a connection whose CONNACK waits in real time (behind a
/// transport thread another test holds) is not closed before the frozen
/// clock reaches its deadline.
const KEEP_ALIVE: u16 = 10;

/// A connection with Keep Alive `KEEP_ALIVE`, its CONNACK read and its
/// transport at rest, on `pool`.
fn keep_alive_peer(
    runtime: &mut Runtime<'_>,
    pool: &Reactors,
    client_id: &[u8],
) -> (ConnectionGeneration, TcpStream) {
    let (generation, _) = peer(runtime);
    let mut client = on_own_reactor(runtime, generation, pool);
    runtime
        .connect(
            generation,
            codec::Connect {
                keep_alive: KEEP_ALIVE,
                ..connect_packet(client_id)
            },
        )
        .unwrap();
    until(runtime, |r| {
        r.session_requests.is_empty() && r.frames.is_empty()
    });
    assert_eq!(read_frame(&mut client).0, 0x20, "CONNACK");
    until(runtime, |r| !r.peers[&generation].io.has_pending_written());
    pump(runtime);
    (generation, client)
}

/// Lets a held transport go on when dropped, on return or on unwind.
pub(super) struct Release(std::sync::mpsc::Sender<()>);

impl Drop for Release {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Writes `bytes` from `client` and stops the transport after the read
/// that takes them from the socket, before it records the packet they
/// frame heard. Dropping the guard lets it go on.
fn held_after_read(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
    client: &mut TcpStream,
    bytes: &[u8],
) -> Release {
    let (at_record, release) = next_read_held(runtime, generation);
    client.write_all(bytes).unwrap();
    at_record
        .recv_timeout(PATIENCE)
        .expect("the transport framed the packet");
    release
}

/// The next turn that reads a packet stops before it records it heard, and says so on
/// what this gives first. Dropping the guard lets it go on.
pub(super) fn next_read_held(
    runtime: &Runtime<'_>,
    generation: ConnectionGeneration,
) -> (std::sync::mpsc::Receiver<()>, Release) {
    let (reached, at_record) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    runtime.peers[&generation].io.before_heard(move || {
        let _ = reached.send(());
        let _ = released.recv_timeout(PATIENCE);
    });
    (at_record, Release(release))
}

/// The instant the Keep Alive of `generation` is first due.
fn keep_alive_due(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> Instant {
    let peer = &runtime.peers[&generation];
    peer.last_heard_or_packet(runtime.started)
        + Duration::from_millis(keep_alive_ms(peer.keep_alive))
        + Duration::from_nanos(1)
}

/// A frozen clock at `at`, or at the real instant if that is later.
fn frozen_at(at: Instant) -> Frozen {
    Frozen::at(at.max(Instant::now()))
}

/// Waits, in real time, for a signal of the coordinator's `Wake`, then
/// serves passes at the frozen instant until `done`: the clock does not
/// move.
fn served_on_signal(
    runtime: &mut Runtime<'_>,
    clock: &Frozen,
    mut done: impl FnMut(&mut Runtime<'_>) -> bool,
) {
    let now = clock.now();
    let deadline = Instant::now() + PATIENCE;
    while !done(runtime) {
        assert!(
            Instant::now() < deadline,
            "the pass after the signal served nothing"
        );
        runtime
            .wake
            .wait_until(Some(Instant::now() + Duration::from_millis(5)));
        runtime.turn_at(now).unwrap();
    }
    assert_eq!(clock.now(), now, "the clock moved");
}

/// Whether `client` has a byte to read now.
fn readable(client: &mut TcpStream) -> bool {
    client.set_nonblocking(true).unwrap();
    let ready = client.peek(&mut [0u8; 1]).is_ok_and(|count| count > 0);
    client.set_nonblocking(false).unwrap();
    ready
}

/// Keep Alive past its deadline, deferred while the transport holds a
/// PINGREQ it read and has not recorded: over a simulated second the
/// coordinator makes about one pass per step of the deferral, not one
/// after another at the same instant.
#[test]
fn a_deferred_keep_alive_is_judged_again_at_a_bounded_rate() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-rate");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let clock = frozen_at(keep_alive_due(runtime, generation));
        let end = clock.now() + Duration::from_secs(1);
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::KeepAlive);
        let passes = served_passes(runtime, &clock, end, |r, now| armed_later.check(r, now));
        let open = !ended(runtime, generation);
        drop(release);
        assert!(
            passes.len() <= PASSES_PER_SECOND,
            "{} passes over {:?} of a deferred Keep Alive",
            passes.len(),
            clock.now() - passes[0]
        );
        assert!(open, "the peer was closed within its grace");
        armed_later.holds();
    });
}

/// The CONNECT deadline past its instant, deferred while the transport
/// holds the CONNECT it read and has not recorded: the same bounded rate.
#[test]
fn a_deferred_connect_deadline_is_judged_again_at_a_bounded_rate() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer_on(runtime, &pool);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let release = held_after_read(
            runtime,
            generation,
            &mut client,
            &connect_v311(b"connect-defer-rate", true),
        );
        let clock = frozen_at(accepted + CONNECT_DEADLINE + Duration::from_nanos(1));
        let end = clock.now() + Duration::from_secs(1);
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::Connect);
        let passes = served_passes(runtime, &clock, end, |r, now| armed_later.check(r, now));
        let open = !ended(runtime, generation);
        drop(release);
        assert!(
            passes.len() <= PASSES_PER_SECOND,
            "{} passes over {:?} of a deferred CONNECT deadline",
            passes.len(),
            clock.now() - passes[0]
        );
        assert!(open, "the peer was closed within its grace");
        armed_later.holds();
    });
}

/// A packet recorded just before the end of the grace moves the basis of
/// Keep Alive, and the next deadline it misses starts a new grace: the
/// rate stays bounded in every second across both deferrals, and the
/// peer is not closed meanwhile.
#[test]
fn a_packet_recorded_before_the_grace_ends_keeps_the_rate_bounded() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-renewed");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let clock = frozen_at(keep_alive_due(runtime, generation));
        let first = clock.now();
        let heard = first + READ_DEFER_GRACE - Duration::from_millis(10);
        let end = heard + Duration::from_millis(keep_alive_ms(KEEP_ALIVE)) + Duration::from_secs(3);
        let mut renewed = false;
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::KeepAlive);
        let passes = served_passes(runtime, &clock, end, |runtime, now| {
            if !renewed && now >= heard {
                runtime.peers[&generation].io.heard_at(now);
                renewed = true;
            } else {
                armed_later.check(runtime, now);
            }
        });
        let open = !ended(runtime, generation);
        drop(release);
        assert!(
            renewed,
            "the run stopped before the packet: {} passes",
            passes.len()
        );
        assert!(
            most_per_second(&passes) <= PASSES_PER_SECOND,
            "{} passes in one second of a deferred Keep Alive ({} over {:?})",
            most_per_second(&passes),
            passes.len(),
            clock.now() - first
        );
        assert!(
            open,
            "the peer was closed though a packet moved its deadline"
        );
        armed_later.holds();
    });
}

/// A PINGREQ the transport releases during the deferral is taken in the
/// pass that the signal of its lane causes, at the same instant: the
/// deferral's step delays no healthy peer.
#[test]
fn a_packet_arriving_during_a_keep_alive_deferral_is_served_at_once() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-healthy");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let clock = frozen_at(keep_alive_due(runtime, generation));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed in its deferral");
        drop(release);
        served_on_signal(runtime, &clock, |r| {
            readable(&mut client) || ended(r, generation)
        });
        assert_eq!(read_frame(&mut client), (0xD0, Vec::new()), "PINGRESP");
        assert!(!ended(runtime, generation));
    });
}

/// A CONNECT the transport releases during the deferral of the CONNECT
/// deadline is taken in the pass the signal of its lane causes, and
/// answered without the clock moving.
#[test]
fn a_connect_arriving_during_its_deadline_deferral_is_served_at_once() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer_on(runtime, &pool);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let release = held_after_read(
            runtime,
            generation,
            &mut client,
            &connect_v311(b"connect-defer-healthy", true),
        );
        let clock = frozen_at(accepted + CONNECT_DEADLINE + Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed in its deferral");
        drop(release);
        served_on_signal(runtime, &clock, |r| {
            r.peers.get(&generation).is_some_and(Peer::connect_taken) || ended(r, generation)
        });
        served_on_signal(runtime, &clock, |r| {
            readable(&mut client) || ended(r, generation)
        });
        assert_eq!(read_frame(&mut client), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// A peer that sent one byte of a PINGREQ and stopped, the byte read, is
/// closed for Keep Alive at its deadline, not at the end of a grace.
#[test]
fn a_byte_and_silence_is_closed_at_the_keep_alive_deadline() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-one-byte");
        client.write_all(&[0xC0]).unwrap();
        let deadline = Instant::now() + PATIENCE;
        let io = &runtime.peers[&generation].io;
        while io.may_have_heard_since(io.heard_mark()) {
            assert!(Instant::now() < deadline, "the transport did not read");
            thread::sleep(Duration::from_millis(1));
        }
        let due = keep_alive_due(runtime, generation);
        let clock = frozen_at(due - Duration::from_nanos(1));
        assert_eq!(
            clock.now(),
            due - Duration::from_nanos(1),
            "the test ran late"
        );
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed before its deadline");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a byte and silence held Keep Alive"
        );
    });
}

/// A peer that sent one byte of its CONNECT and stopped, the byte read,
/// is closed at the CONNECT deadline, not at the end of a grace.
#[test]
fn a_byte_and_silence_is_closed_at_the_connect_deadline() {
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer(runtime);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        client.write_all(&[0x10]).unwrap();
        let deadline = Instant::now() + PATIENCE;
        let io = &runtime.peers[&generation].io;
        while io.may_have_heard_since(io.heard_mark()) {
            assert!(Instant::now() < deadline, "the transport did not read");
            thread::sleep(Duration::from_millis(1));
        }
        let clock = frozen_at(accepted + CONNECT_DEADLINE);
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed before its deadline");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a byte and silence held the CONNECT deadline"
        );
    });
}

/// How long the whole process stops inside a pass in the witnesses below:
/// longer than the grace.
const STOP: Duration = READ_DEFER_GRACE.saturating_add(Duration::from_secs(1));

/// The check of `generation` in a pass whose clock was read at `pass`,
/// the process having stopped since then until the frozen clock: what a
/// stop between the pass's clock read and the check leaves.
fn checked_after_a_stop(
    runtime: &mut Runtime<'_>,
    generation: ConnectionGeneration,
    pass: Instant,
) {
    runtime.pass_now = Some(pass);
    let checked = runtime.peer_deadline_check(generation, pass, false, false);
    runtime.pass_now = None;
    checked.unwrap();
}

/// The process stops for longer than the grace after a pass read its
/// clock, past the Keep Alive of a peer whose PINGREQ, sent in time, its
/// transport read and has not recorded, and before the pass's check
/// reaches the peer: the deferral the check records gives the grace from
/// when the broker runs again, not from the pass's stale clock. The next
/// pass defers the judgment again, and the PINGREQ is served in the pass
/// its lane's signal causes.
#[test]
fn a_stop_inside_a_pass_does_not_spend_the_read_grace() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-stopped");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let pass = keep_alive_due(runtime, generation);
        let clock = frozen_at(pass + STOP);
        checked_after_a_stop(runtime, generation, pass);
        assert!(!ended(runtime, generation), "closed in its deferral");
        runtime.turn_at(clock.now()).unwrap();
        let open = !ended(runtime, generation);
        drop(release);
        assert!(
            open,
            "a stop inside a pass spent the grace of a PINGREQ sent in time"
        );
        served_on_signal(runtime, &clock, |r| {
            readable(&mut client) || ended(r, generation)
        });
        assert_eq!(read_frame(&mut client), (0xD0, Vec::new()), "PINGRESP");
        assert!(!ended(runtime, generation));
    });
}

/// The same stop past the CONNECT deadline of a peer whose CONNECT, sent
/// in time, its transport read and has not recorded: the CONNECT is taken
/// and answered after the stop.
#[test]
fn a_stop_inside_a_pass_does_not_spend_the_connect_read_grace() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer_on(runtime, &pool);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let release = held_after_read(
            runtime,
            generation,
            &mut client,
            &connect_v311(b"connect-defer-stopped", true),
        );
        let pass = accepted + CONNECT_DEADLINE + Duration::from_nanos(1);
        let clock = frozen_at(pass + STOP);
        checked_after_a_stop(runtime, generation, pass);
        assert!(!ended(runtime, generation), "closed in its deferral");
        runtime.turn_at(clock.now()).unwrap();
        let open = !ended(runtime, generation);
        drop(release);
        assert!(
            open,
            "a stop inside a pass spent the grace of a CONNECT sent in time"
        );
        served_on_signal(runtime, &clock, |r| {
            r.peers.get(&generation).is_some_and(Peer::connect_taken) || ended(r, generation)
        });
        served_on_signal(runtime, &clock, |r| {
            readable(&mut client) || ended(r, generation)
        });
        assert_eq!(read_frame(&mut client), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// After the same stop, a peer whose transport never records what it
/// read is still closed for Keep Alive once the grace has passed from
/// when the broker ran again: the stop moves the grace's start, not its
/// bound.
#[test]
fn a_stop_inside_a_pass_leaves_the_read_grace_bounded() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-stopped-held");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let pass = keep_alive_due(runtime, generation);
        let clock = frozen_at(pass + STOP);
        let resumed = clock.now();
        checked_after_a_stop(runtime, generation, pass);
        let mut closed_at = None;
        served_passes(
            runtime,
            &clock,
            resumed + READ_DEFER_GRACE + Duration::from_secs(1),
            |r, now| {
                if closed_at.is_none() && ended(r, generation) {
                    closed_at = Some(now);
                }
            },
        );
        drop(release);
        let closed_at = closed_at.expect("the grace held a peer that recorded nothing");
        assert!(
            closed_at > resumed + READ_DEFER_GRACE,
            "closed {:?} after the broker ran again, within its grace",
            closed_at - resumed
        );
        assert!(
            closed_at <= resumed + READ_DEFER_GRACE + READ_DEFER_STEP,
            "closed {:?} after the broker ran again",
            closed_at - resumed
        );
    });
}

/// A CONNECT deferred at its deadline, then recorded by its transport
/// within the grace, before a later pass's check reads the mark, and the
/// process stops inside that pass past the grace: the grace is judged at
/// the pass's clock, at which the CONNECT was received within it, and the
/// next pass takes the CONNECT from its lane and answers it.
#[test]
fn a_connect_recorded_within_the_grace_is_answered_after_a_stop() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = accepted_peer_on(runtime, &pool);
        let accepted = runtime.peers[&generation].created_instant(runtime.started);
        let release = held_after_read(
            runtime,
            generation,
            &mut client,
            &connect_v311(b"connect-recorded-stopped", true),
        );
        let first = accepted + CONNECT_DEADLINE + Duration::from_nanos(1);
        let clock = frozen_at(first);
        let first = clock.now();
        runtime.turn_at(first).unwrap();
        assert!(!ended(runtime, generation), "closed in its deferral");
        let mark = runtime.peers[&generation].io.heard_mark();
        drop(release);
        let deadline = Instant::now() + PATIENCE;
        while runtime.peers[&generation].io.heard_mark() == mark {
            assert!(Instant::now() < deadline, "the transport did not record");
            thread::sleep(Duration::from_millis(1));
        }
        clock.advance(STOP);
        checked_after_a_stop(runtime, generation, first + Duration::from_secs(1));
        assert!(
            !ended(runtime, generation),
            "closed although its CONNECT was received within the grace"
        );
        served_on_signal(runtime, &clock, |r| {
            r.peers.get(&generation).is_some_and(Peer::connect_taken) || ended(r, generation)
        });
        served_on_signal(runtime, &clock, |r| {
            readable(&mut client) || ended(r, generation)
        });
        assert_eq!(read_frame(&mut client), (0x20, vec![0, 0]), "CONNACK");
    });
}

/// Keep Alive does not close a client that waits for room, and whose bytes the
/// broker leaves in its socket, however long: it is judged again each second.
/// One that waits too, and of which the broker has read all, is silent.
#[test]
fn keep_alive_spares_a_client_whose_bytes_are_left_unread() {
    use super::arriving_room::{connected_for, message, small_room, until_read};
    with_runtime(128, |runtime, _| {
        let room = small_room(runtime);
        let [
            (holds, mut holder),
            (sends, mut sender),
            (stops, mut stopped),
        ] = [
            (&b"holds"[..], 0),
            (&b"sends"[..], KEEP_ALIVE),
            (&b"stops"[..], KEEP_ALIVE),
        ]
        .map(|(name, time)| connected_for(runtime, name, codec::Version::V311, time));
        pump(runtime);
        // The core does not see the packet that fills the room.
        let mut held = runtime.peers.remove(&holds).unwrap();
        (runtime.peer_deadlines).forget(holds, &held, runtime.started);
        held.armed = 0;
        holder.write_all(&message(1, 1, 45_000)).unwrap();
        // Whole: one that still arrives is not for the store to give back.
        until_read(|| held.io.has_pending_incoming() && room.count() > 40_000);
        // It fits in the room once the store has given back that one. The first
        // to wait has sent 2 KiB, what the broker reads of it without room, and
        // in two parts, so that nothing of them waits in the transport.
        let packet = message(1, 1, 30_000);
        stopped.write_all(&packet[..1_000]).unwrap();
        until_read(|| runtime.peers[&stops].io.held_input() > 900);
        stopped.write_all(&packet[1_000..2_048]).unwrap();
        until_read(|| runtime.peers[&stops].io.leaves_unread());
        sender.write_all(&packet).unwrap();
        until_read(|| runtime.peers[&sends].io.leaves_unread());
        let due = [sends, stops].map(|generation| keep_alive_due(runtime, generation));
        let clock = frozen_at(due[0].max(due[1]));
        let end = clock.now() + Duration::from_secs(60);
        let mut armed_later = ArmedLater::new(sends, PeerDeadline::KeepAlive);
        let mut closed = None;
        let passes = served_passes(runtime, &clock, end, |runtime, now| {
            armed_later.check(runtime, now);
            if ended(runtime, stops) {
                closed.get_or_insert(now);
            }
        });
        assert_eq!(closed, passes.first().copied(), "a silent client");
        assert!(!ended(runtime, sends), "closed though it has sent more");
        assert!(passes.len() < 60 * 10, "{} passes", passes.len());
        armed_later.holds();
        runtime.peers.insert(holds, held);
    });
}

/// A client that sends a long packet without a pause is not silent, however late
/// the broker reads it: each turn that leaves bytes of it in the socket gives its
/// client time again. Here one turn every four seconds, from the end of its Keep
/// Alive on.
#[test]
fn keep_alive_spares_a_client_whose_long_packet_is_read_slowly() {
    use super::arriving_room::{connected_for, message};
    const LATE: Duration = Duration::from_secs(4);
    // More than a turn reads.
    const PLENTY: usize = net::TURN_BYTES + net::READ_BUFFER;
    net::reactor::count_reads_for_test();
    with_runtime(128, |runtime, _| {
        // It ends its transport with the test.
        let owner = Reactors::inline_for_test();
        let (generation, _) = connected_for(runtime, b"long", codec::Version::V311, KEEP_ALIVE);
        let (mut client, socket) = test_connection();
        (socket2::SockRef::from(&socket).set_recv_buffer_size(1 << 20)).unwrap();
        let seen = socket.try_clone().unwrap();
        moved_to(runtime, generation, &owner.0, socket);
        let packet = message(0, 0, 1_000_000);
        let length = packet.len();
        let sends = thread::spawn(move || {
            client.write_all(&packet).unwrap();
            client
        });
        let read = |runtime: &Runtime<'_>| {
            let progress = runtime.peers[&generation].io.output_progress();
            progress.received as usize
        };
        let clock = frozen_at(keep_alive_due(runtime, generation));
        let start = clock.now();
        while read(runtime) < length {
            let waits = PLENTY.min(length - read(runtime));
            super::arriving_room::until_read(|| {
                seen.peek(&mut vec![0; waits]).is_ok_and(|n| n == waits)
            });
            served_passes(runtime, &clock, clock.now() + LATE, |runtime, now| {
                let late = now - start;
                assert!(!ended(runtime, generation), "closed after {late:?}");
            });
            owner.pass(Duration::ZERO);
        }
        let late = clock.now() - start;
        assert!(late > 2 * READ_DEFER_GRACE, "read in {late:?}");
        sends.join().unwrap();
    });
}
