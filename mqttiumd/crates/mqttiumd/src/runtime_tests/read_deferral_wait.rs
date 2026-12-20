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

/// The instants a deferred deadline may be judged at over a simulated
/// second: one per 20 ms step of the deferral, one at the end of its
/// grace, and one where a packet moved its basis. The run's other work
/// (a message-expiry sweep, whose answer comes from the writer's thread in
/// real time) adds passes between them, at instants the deadline is not
/// due, and is not counted.
const JUDGMENTS_PER_SECOND: usize = 1000 / 20 + 2;
/// The distinct instants a served run may wake at over a simulated second
/// while one deadline is deferred: one per 20 ms of the deferral, and a few
/// for the run's other deadlines. The passes it makes at one instant (the
/// writer's thread answers in real time) are not counted; a run that never
/// leaves an instant fails at the watchdog.
const WAKES_PER_SECOND: usize = 1000 / 20 + 20;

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
        .entries()
        .filter(|&(_, g, k)| g == generation && k == kind)
        .map(|(at, ..)| at)
        .min()
}

/// What a served run did: its passes, and the distinct instants at which
/// the watched deadline was due when the pass began (the index's entry at
/// or before the pass's instant): the instants it was judged at.
struct Served {
    passes: usize,
    judged: Vec<Instant>,
    /// The distinct instants of the passes.
    woke: Vec<Instant>,
}

/// The largest number of `instants` in one second, counted from `first`.
fn most_per_second(instants: &[Instant], first: Instant) -> usize {
    let mut seconds: BTreeMap<u64, usize> = BTreeMap::new();
    for &at in instants {
        *seconds.entry((at - first).as_secs()).or_default() += 1;
    }
    seconds.into_values().max().unwrap_or(0)
}

impl Served {
    /// The largest number of distinct pass instants in one second of the
    /// run, counted from `first`.
    fn most_woke_per_second(&self, first: Instant) -> usize {
        most_per_second(&self.woke, first)
    }

    /// The largest number of judgments in one second of the run, counted
    /// from `first`.
    fn most_judged_per_second(&self, first: Instant) -> usize {
        most_per_second(&self.judged, first)
    }
}

/// Serves the run on `clock` until it reaches `until`, within the real
/// watchdog `PATIENCE`: each pass ends in another pass, or in the wait it
/// computes, to whose instant the clock moves. `each` runs after every
/// pass with its instant. The deadline of `kind` of `generation` is
/// watched: the instants it was due at a pass are recorded.
fn served_passes(
    runtime: &mut Runtime<'_>,
    clock: &Frozen,
    until: Instant,
    (generation, kind): (ConnectionGeneration, PeerDeadline),
    mut each: impl FnMut(&Runtime<'_>, Instant),
) -> Served {
    let _uncapped = Uncapped::on();
    let mut served = Served {
        passes: 0,
        judged: Vec::new(),
        woke: Vec::new(),
    };
    let watchdog = Instant::now() + PATIENCE;
    while clock.now() < until {
        assert!(
            Instant::now() < watchdog,
            "the run stayed at {:?} for {} passes",
            clock.now(),
            served.passes
        );
        let now = clock.now();
        if served.woke.last() != Some(&now) {
            served.woke.push(now);
        }
        if armed(runtime, generation, kind).is_some_and(|at| at <= now)
            && served.judged.last() != Some(&now)
        {
            served.judged.push(now);
        }
        let before = runtime.progress;
        runtime.turn_at(now).unwrap();
        served.passes += 1;
        let end = runtime.end_pass(runtime.progress == before, true, now);
        each(runtime, now);
        if let Some(wait) = end.wait_until() {
            let at = wait.map_or(until, |at| at.min(until));
            if at > now {
                clock.advance(at - now);
            }
        }
    }
    served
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
    client
}

/// `accepted_peer`, its transport on `pool`.
fn accepted_peer_on(
    runtime: &mut Runtime<'_>,
    pool: &Reactors,
) -> (ConnectionGeneration, TcpStream) {
    let (generation, _) = accepted_peer(runtime);
    (generation, on_own_reactor(runtime, generation, pool))
}

/// A connection with Keep Alive 1, its CONNACK read and its transport at
/// rest, on `pool`.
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
                keep_alive: 1,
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
struct Release(std::sync::mpsc::Sender<()>);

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
    let (reached, at_record) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    runtime.peers[&generation].io.before_heard(move || {
        let _ = reached.send(());
        let _ = released.recv_timeout(PATIENCE);
    });
    client.write_all(bytes).unwrap();
    at_record
        .recv_timeout(PATIENCE)
        .expect("the transport framed the packet");
    Release(release)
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
/// coordinator judges it again at about one instant per step of the
/// deferral, not one pass after another at the same instant: the run
/// reaches the end of the second, and the instants at which the deadline
/// was due are counted, not the passes the run's other work adds.
#[test]
fn a_deferred_keep_alive_is_judged_again_at_a_bounded_rate() {
    let pool = Reactors::new(1).unwrap();
    with_runtime(128, |runtime, _| {
        let (generation, mut client) = keep_alive_peer(runtime, &pool, b"defer-rate");
        let release = held_after_read(runtime, generation, &mut client, &[0xC0, 0]);
        let clock = frozen_at(keep_alive_due(runtime, generation));
        let end = clock.now() + Duration::from_secs(1);
        let first = clock.now();
        let watched = (generation, PeerDeadline::KeepAlive);
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::KeepAlive);
        let served = served_passes(runtime, &clock, end, watched, |r, now| {
            armed_later.check(r, now);
        });
        let open = !ended(runtime, generation);
        drop(release);
        assert_eq!(
            clock.now(),
            end,
            "{} passes stopped {:?} into a deferred Keep Alive",
            served.passes,
            clock.now() - first
        );
        assert!(
            served.most_woke_per_second(first) <= WAKES_PER_SECOND,
            "the run woke at {} instants in one second ({} passes)",
            served.most_woke_per_second(first),
            served.passes
        );
        assert!(
            (1..=JUDGMENTS_PER_SECOND).contains(&served.judged.len()),
            "a deferred Keep Alive judged at {} instants over {:?} ({} passes)",
            served.judged.len(),
            clock.now() - first,
            served.passes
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
        let first = clock.now();
        let watched = (generation, PeerDeadline::Connect);
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::Connect);
        let served = served_passes(runtime, &clock, end, watched, |r, now| {
            armed_later.check(r, now);
        });
        let open = !ended(runtime, generation);
        drop(release);
        assert_eq!(
            clock.now(),
            end,
            "{} passes stopped {:?} into a deferred CONNECT deadline",
            served.passes,
            clock.now() - first
        );
        assert!(
            served.most_woke_per_second(first) <= WAKES_PER_SECOND,
            "the run woke at {} instants in one second ({} passes)",
            served.most_woke_per_second(first),
            served.passes
        );
        assert!(
            (1..=JUDGMENTS_PER_SECOND).contains(&served.judged.len()),
            "a deferred CONNECT deadline judged at {} instants over {:?} ({} passes)",
            served.judged.len(),
            clock.now() - first,
            served.passes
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
        let heard = first + net::PARTIAL_PACKET_TIMEOUT - Duration::from_millis(10);
        let end = first + Duration::from_secs(8);
        let mut renewed = false;
        let watched = (generation, PeerDeadline::KeepAlive);
        let mut armed_later = ArmedLater::new(generation, PeerDeadline::KeepAlive);
        let served = served_passes(runtime, &clock, end, watched, |runtime, now| {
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
            served.passes
        );
        assert_eq!(
            clock.now(),
            end,
            "{} passes stopped {:?} into a deferred Keep Alive",
            served.passes,
            clock.now() - first
        );
        assert!(
            served.most_woke_per_second(first) <= WAKES_PER_SECOND,
            "the run woke at {} instants in one second ({} passes)",
            served.most_woke_per_second(first),
            served.passes
        );
        assert!(
            served.most_judged_per_second(first) <= JUDGMENTS_PER_SECOND,
            "a deferred Keep Alive judged at {} instants in one second ({} over {:?}, {} passes)",
            served.most_judged_per_second(first),
            served.judged.len(),
            clock.now() - first,
            served.passes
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
            (generation, PeerDeadline::KeepAlive),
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
