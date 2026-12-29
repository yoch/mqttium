//! The native settings that bound the run (`mqttiumd_*`, `settings.rs`)
//! take effect: each test runs with a value other than the default and
//! observes the bound at that value.
use super::*;

/// A stepped writer for `path`, its thread not yet started.
fn stepped(
    path: &Path,
    events: &Events,
    cancel: &Arc<AtomicBool>,
) -> (Writer, crate::writer::WriterStart) {
    Writer::stepped(
        path.to_owned(),
        events.clone(),
        Hooks::default(),
        cancel.clone(),
        Arc::new(crate::session_time::SystemClock::new().unwrap()),
        None,
        false,
        crate::stored_memory::StorageMode::Durable,
    )
    .unwrap()
}

/// `limits` with the run's time bounds replaced by `bounds`.
fn with_bounds(bounds: crate::settings::Bounds) -> Limits {
    let settings = crate::settings::Settings {
        bounds,
        ..crate::settings::Settings::default()
    };
    Limits::BOUNDED.with_settings(settings.applied())
}

/// `mqttiumd_startup_timeout`: a writer whose start-up does not end is
/// refused at the configured bound (11 s), not at the default (10 s).
#[test]
fn the_startup_timeout_bounds_the_wait_for_the_writer() {
    let directory = Directory::new();
    let events = Events::open_at(
        &directory.0.join("events.jsonl"),
        crate::events::Level::Audit,
    )
    .unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = stepped(&directory.0.join("store.sqlite"), &events, &cancel);
    // Held before it opens its store: its boot never comes in time.
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let held = thread::spawn(move || {
        let _ = gate.recv_timeout(PATIENCE);
        drop(start);
    });
    let bound = Duration::from_secs(11);
    let started = Instant::now();
    let result = run_inner(
        &"127.0.0.1:0".parse().unwrap(),
        Hooks::default(),
        &events,
        cancel.clone(),
        StoreHandle::Threaded(&mut writer),
        None,
        None,
        with_bounds(crate::settings::Bounds {
            startup: bound,
            ..crate::settings::Bounds::DEFAULT
        }),
    );
    let took = started.elapsed();
    drop(open);
    held.join().unwrap();
    assert_eq!(
        result.as_ref().err().map(|failure| failure.code),
        Some("startup_deadline")
    );
    assert!(
        took >= bound && took < bound + Duration::from_secs(1),
        "refused after {took:?}, not at the configured {bound:?}"
    );
}

/// The bound of the start-up is on the store's progress: one that goes on
/// completing steps is waited for past it, and one that completes none is
/// refused at it. After a stop is asked for, its steps extend nothing.
#[test]
fn a_store_that_advances_is_waited_for_past_the_start_up_bound() {
    use super::super::start::opened_store;
    use mqttiumd_store_api::progress::{Progress, advance};
    let bound = Duration::from_secs(2);
    let nobody = crate::service_manager::ServiceManager::default();
    let cancel = AtomicBool::new(false);
    let opening = Progress::default();
    let (boot, waited) = std::sync::mpsc::channel();
    let started = Instant::now();
    let opened = thread::scope(|scope| {
        scope.spawn(|| {
            opening.watch(|| {
                for _ in 0..30 {
                    thread::sleep(Duration::from_millis(100));
                    assert!(advance());
                }
            });
            boot.send(()).unwrap();
        });
        opened_store(&waited, &opening, &cancel, bound, &nobody)
    });
    assert!(opened.is_ok(), "{opened:?}");
    assert!(started.elapsed() > bound);
    let started = Instant::now();
    let refused = opened_store(
        &waited,
        &opening,
        &cancel,
        Duration::from_millis(50),
        &nobody,
    );
    assert_eq!(refused.unwrap_err().code, "startup_deadline");
    assert!(started.elapsed() >= Duration::from_millis(50));
    cancel.store(true, Ordering::Relaxed);
    let ended = AtomicBool::new(false);
    let stopped = thread::scope(|scope| {
        scope.spawn(|| {
            opening.watch(|| {
                while !ended.load(Ordering::Relaxed) {
                    assert!(advance());
                    thread::sleep(Duration::from_millis(1));
                }
            });
        });
        let stopped = opened_store(
            &waited,
            &opening,
            &cancel,
            Duration::from_millis(300),
            &nobody,
        );
        ended.store(true, Ordering::Relaxed);
        stopped
    });
    assert_eq!(stopped.unwrap_err().code, "startup_cancelled");
}

/// `mqttiumd_stop_timeout`: a writer that does not answer its Stop is
/// reported incomplete at the configured bound (2 s), not at the default
/// (60 s).
#[test]
fn the_stop_timeout_bounds_the_wait_for_the_writer_to_stop() {
    let directory = Directory::new();
    let event_path = directory.0.join("events.jsonl");
    let events = Events::open_at(&event_path, crate::events::Level::Audit).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let (mut writer, start) = stepped(&directory.0.join("store.sqlite"), &events, &cancel);
    // Its store opened, its loop held: the Stop is never answered in time.
    let writer_loop = start.boot().expect("the store opens");
    writer.boot.try_recv().unwrap().unwrap();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let held = thread::spawn(move || {
        let _ = gate.recv_timeout(PATIENCE);
        drop(writer_loop);
    });
    let budget = Duration::from_secs(2);
    let mut stop = StopWait::for_test(&events, budget);
    let started = Instant::now();
    let run = super::super::start::finish_threaded_within(
        &mut writer,
        &events,
        &cancel,
        Ok(()),
        &mut stop,
    );
    let took = started.elapsed();
    drop(open);
    held.join().unwrap();
    assert!(
        matches!(&run, Err(failure) if failure.code == "writer_shutdown_deadline"),
        "{run:?}"
    );
    assert!(
        took >= budget && took < budget + Duration::from_secs(1),
        "reported after {took:?}, not at the configured {budget:?}"
    );
}

/// Whether the connection is closed or closing for a reason.
fn ended(runtime: &Runtime<'_>, generation: ConnectionGeneration) -> bool {
    runtime
        .peers
        .get(&generation)
        .is_none_or(|peer| peer.retire_code().is_some())
}

/// `runtime` under the time bounds `bounds`, as a run configured with them.
fn bounded(runtime: &mut Runtime<'_>, bounds: crate::settings::Bounds) {
    runtime.limits.settings.bounds = bounds;
    runtime.peer_deadlines.bounds = bounds;
}

/// `mqttiumd_connect_timeout`: a connection that sends no CONNECT is
/// closed one nanosecond past the configured deadline (1 s), not at the
/// default (3 s).
#[test]
fn the_connect_timeout_closes_a_connection_without_connect() {
    with_runtime(128, |runtime, _| {
        let connect = Duration::from_secs(1);
        bounded(
            runtime,
            crate::settings::Bounds {
                connect,
                ..crate::settings::Bounds::DEFAULT
            },
        );
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = accepted_peer(runtime);
        let created = runtime.peers[&generation].created_instant(runtime.started);
        runtime.turn_at(clock.now()).unwrap();
        clock.advance(created + connect - clock.now());
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed before its deadline");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a connection silent past the configured CONNECT deadline is still open"
        );
    });
}

/// `mqttiumd_credit_timeout`: a packet waiting for a credit closes its
/// connection one nanosecond past the configured wait (1 s), not at the
/// default (60 s).
#[test]
fn the_credit_timeout_closes_a_connection_waiting_for_a_credit() {
    with_runtime(128, |runtime, _| {
        let credit = Duration::from_secs(1);
        bounded(
            runtime,
            crate::settings::Bounds {
                credit,
                ..crate::settings::Bounds::DEFAULT
            },
        );
        let clock = crate::mono::Frozen::at(Instant::now());
        // Its CONNECT deadline is the test's patience, far past the wait.
        let (generation, _socket) = peer(runtime);
        runtime.turn_at(clock.now()).unwrap();
        let since = clock.now();
        runtime
            .peers
            .get_mut(&generation)
            .unwrap()
            .cold_mut()
            .capacity_wait = Some(since);
        runtime.capacity_waiters += 1;
        runtime.pending_peers.insert(generation);
        clock.advance(credit);
        runtime.turn_at(clock.now()).unwrap();
        assert!(!ended(runtime, generation), "closed before its wait ended");
        clock.advance(Duration::from_nanos(1));
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            ended(runtime, generation),
            "a connection waiting past the configured credit wait is still open"
        );
    });
}

/// The process stops for longer than the credit wait after a pass read
/// its clock, and that pass then returns a credit (a connection's close
/// applied): the progress is the instant the credit returned, after the
/// stop, and a connection waiting for a credit is not closed at the next
/// pass for a wait the stop made.
#[test]
fn a_stop_inside_a_pass_does_not_spend_the_credit_wait() {
    with_runtime(128, |runtime, _| {
        let credit = Duration::from_secs(1);
        bounded(
            runtime,
            crate::settings::Bounds {
                credit,
                ..crate::settings::Bounds::DEFAULT
            },
        );
        let (other, _other_client) = connected(runtime, b"credit-returned");
        let clock = crate::mono::Frozen::at(Instant::now());
        let (generation, _socket) = peer(runtime);
        runtime.turn_at(clock.now()).unwrap();
        let since = clock.now();
        runtime
            .peers
            .get_mut(&generation)
            .unwrap()
            .cold_mut()
            .capacity_wait = Some(since);
        runtime.capacity_waiters += 1;
        runtime.pending_peers.insert(generation);
        let pass = since + credit / 2;
        clock.advance(credit * 3);
        runtime.pass_now = Some(pass);
        let returned = runtime
            .queue(Input::ConnectionClosed { connection: other })
            .and_then(|()| runtime.drain_inputs());
        runtime.pass_now = None;
        returned.unwrap();
        assert_eq!(
            runtime.progress_at.credit,
            clock.now(),
            "the credit progress is not the instant the credit returned"
        );
        runtime.turn_at(clock.now()).unwrap();
        assert!(
            !ended(runtime, generation),
            "a stop inside a pass spent the credit wait"
        );
    });
}

/// Gives `runtime` two TLS listeners with two places each.
fn two_tls_listeners(runtime: &mut Runtime<'_>, directory: &Path) {
    let pki = directory.join("pki");
    let status = crate::child_spawns::output(
        std::process::Command::new("python3")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/pki/demo-pki.py"))
            .arg(&pki),
    )
    .expect("local demo credential generator");
    assert!(
        status.status.success(),
        "local TLS fixture generation failed"
    );
    let security = Security::load(&crate::security::TlsFiles {
        cert: pki.join("server.crt"),
        key: pki.join("server.key"),
        client_ca: pki.join("ca.crt"),
        identities: pki.join("identities.json"),
    })
    .unwrap();
    runtime.listeners = [0, 1]
        .map(|id| {
            let mut listener = ListenerRuntime::single(Some(&security)).remove(0);
            listener.id = crate::security::ListenerId(id);
            listener.places = net::Places::new(2);
            listener
        })
        .into();
}

/// `mqttiumd_tls_max_handshakes`: each TLS listener has its own places. A
/// client past them waits, whatever the other listener has, until a
/// handshake of its own listener ends, here by the close of its connection.
#[test]
fn the_tls_max_handshakes_holds_back_the_next_handshake() {
    with_runtime(128, |runtime, directory| {
        two_tls_listeners(runtime, directory);
        let places = |runtime: &Runtime<'_>| {
            let of = |listener: &ListenerRuntime| listener.places.taken_and_waiting();
            [&runtime.listeners[0], &runtime.listeners[1]].map(of)
        };
        let reach = |runtime: &mut Runtime<'_>, expected: [(usize, usize); 2]| {
            let deadline = Instant::now() + PATIENCE;
            while places(runtime) != expected {
                assert!(Instant::now() < deadline, "{:?}", places(runtime));
                thread::sleep(Duration::from_millis(1));
            }
        };
        let hello = client_hello();
        let stalled = |runtime: &mut Runtime<'_>, listener: u16| {
            let (mut client, server) = test_connection();
            assert!(
                runtime
                    .accept(crate::security::ListenerId(listener), server)
                    .unwrap()
            );
            client.write_all(&hello).unwrap();
            client
        };
        let mut clients = Vec::new();
        for expected in [(1, 0), (2, 0), (2, 1), (2, 2)] {
            clients.push(stalled(runtime, 0));
            reach(runtime, [expected, (0, 0)]);
        }
        clients.push(stalled(runtime, 1));
        reach(runtime, [(2, 2), (1, 0)]);
        let first = *runtime.peers.keys().min().unwrap();
        runtime.close(first, "test_closed").unwrap();
        reach(runtime, [(2, 1), (1, 0)]);
    });
}

/// Gives `runtime` two TLS listeners, a plain one, and room for 12 connections;
/// a handshake may take `timeout`.
fn twelve_rooms(runtime: &mut Runtime<'_>, directory: &Path, timeout: Duration) {
    two_tls_listeners(runtime, directory);
    let mut plain = ListenerRuntime::single(None).remove(0);
    plain.id = crate::security::ListenerId(2);
    runtime.listeners.push(plain);
    runtime.limits.connections = 12;
    runtime.limits.settings.bounds.tls_handshake = timeout;
}

/// Whether a client that connects to `listener` is taken at once.
fn taken_at_once(runtime: &mut Runtime<'_>, clients: &mut Vec<TcpStream>, listener: u16) -> bool {
    let (client, server) = test_connection();
    clients.push(client);
    runtime
        .accept(crate::security::ListenerId(listener), server)
        .unwrap()
}

/// The numbers of the connections open.
fn held(runtime: &Runtime<'_>) -> Vec<u64> {
    let mut held: Vec<_> = runtime.peers.keys().map(|peer| peer.get()).collect();
    held.sort_unstable();
    held
}

/// Runs until no more than `waiting` transports wait for room.
fn until_taken(runtime: &mut Runtime<'_>, waiting: usize) {
    let deadline = Instant::now() + PATIENCE;
    while runtime.newcomers.len() > waiting {
        assert!(Instant::now() < deadline, "the room never came");
        pump(runtime);
        runtime.accept_newcomers().unwrap();
        thread::sleep(Duration::from_millis(1));
    }
}

/// The connections of a TLS listener whose handshake is not over hold at most
/// as much room as they leave free, whether their clients have spoken or not.
/// The next one waits, and nobody is closed for it; the other listeners are
/// served meanwhile.
#[test]
fn the_arrivals_of_a_listener_hold_no_more_room_than_they_leave() {
    with_runtime(128, |runtime, directory| {
        // Nobody is late here.
        twelve_rooms(runtime, directory, Duration::from_secs(8000));
        let clients = &mut Vec::new();
        for _ in 0..6 {
            assert!(taken_at_once(runtime, clients, 0));
        }
        let first = held(runtime)[0];
        assert!(!taken_at_once(runtime, clients, 0), "a seventh was taken");
        assert!(runtime.accept_waits(crate::security::ListenerId(0)));
        assert!(!runtime.accept_waits(crate::security::ListenerId(2)));
        // Six rooms are left to the others.
        for listener in [1, 1, 1, 2, 2, 2] {
            assert!(taken_at_once(runtime, clients, listener));
        }
        let hello = client_hello();
        for client in &mut clients[..6] {
            client.write_all(&hello).unwrap();
        }
        until(runtime, |r| {
            r.listeners[0].places.taken_and_waiting() == (2, 4)
        });
        // On the full broker a client of the plain listener waits too, for the
        // end of a handshake.
        assert!(!taken_at_once(runtime, clients, 2));
        for _ in 0..3 {
            runtime.accept_newcomers().unwrap();
            pump(runtime);
        }
        let all: Vec<_> = (first..first + 12).collect();
        assert_eq!((held(runtime), runtime.newcomers.len()), (all, 2));
        runtime
            .close(ConnectionGeneration::new(first), "test_closed")
            .unwrap();
        until_taken(runtime, 1);
        // It has the room; the listener that is crowded still waits.
        let all: Vec<_> = (first + 1..first + 13).collect();
        assert_eq!((held(runtime), runtime.newcomers.len()), (all, 1));
        assert!(runtime.accept_waits(crate::security::ListenerId(0)));
    });
}

/// Late connections count as room for the others, and keep theirs as long as
/// some is free: 12 silent ones fill the broker. Then a newcomer has the room
/// of the oldest, one for one, first on its own listener. All may speak at
/// once: a client of the plain listener has the room of one that has no place
/// yet, never of one that has.
#[test]
fn late_connections_lose_their_room_on_a_full_broker_only() {
    with_runtime(128, |runtime, directory| {
        // A client is late after two seconds.
        twelve_rooms(runtime, directory, Duration::from_secs(16));
        let clients = &mut Vec::new();
        for _ in 0..4 {
            assert!(taken_at_once(runtime, clients, 0));
        }
        let first = held(runtime)[0];
        until(runtime, |r| r.listeners[0].places.late() == 4);
        // Eight rooms are free, and those four can be: six at once leave six.
        for _ in 0..6 {
            assert!(taken_at_once(runtime, clients, 1));
        }
        assert!(!taken_at_once(runtime, clients, 1), "a seventh was taken");
        until_taken(runtime, 0);
        // It has a room once one of the six is late. With the six late, the
        // next has one at once, and those that lose theirs below are known.
        until(runtime, |r| r.listeners[1].places.late() >= 6);
        assert!(taken_at_once(runtime, clients, 1));
        let numbers = |held: std::ops::Range<u64>| held.map(|n| first + n).collect::<Vec<_>>();
        assert_eq!(held(runtime), numbers(0..12), "one was closed");
        assert!(!taken_at_once(runtime, clients, 1), "the broker is full");
        until_taken(runtime, 0);
        let expected = [numbers(0..4), numbers(5..13)].concat();
        assert_eq!(held(runtime), expected, "its own oldest");
        let hello = client_hello();
        // A room was taken from under the fifth: it is closed.
        for client in &mut clients[..12] {
            let _ = client.write_all(&hello);
        }
        until(runtime, |r| {
            [0, 1].map(|n| r.listeners[n].places.taken_and_waiting()) == [(2, 2), (2, 5)]
        });
        for _ in 0..3 {
            assert!(!taken_at_once(runtime, clients, 2));
            until_taken(runtime, 0);
        }
        let now = held(runtime);
        assert_eq!(now.len(), 12);
        // The three that spoke and had no place, the oldest of all first.
        let gone: Vec<_> = expected.iter().filter(|n| !now.contains(n)).collect();
        assert_eq!(gone.len(), 3, "{gone:?}");
        assert!(gone[0] < &(first + 4) && gone[1] < &(first + 4) && gone[2] > &(first + 4));
        assert_eq!(
            [0, 1].map(|n| runtime.listeners[n].places.taken_and_waiting()),
            [(2, 0), (2, 4)]
        );
    });
}

/// A full broker, where one silent client has the last room of each of the TLS
/// listeners `flooded`, and the next one is always there. A client of the
/// plain listener comes: how many of those silent ones are taken before it.
fn taken_before_a_plain_client(flooded: &[u16]) -> usize {
    let mut before = None;
    with_runtime(128, |runtime, directory| {
        // A client is late after a quarter of a second.
        twelve_rooms(runtime, directory, Duration::from_secs(2));
        let clients = &mut Vec::new();
        let (lanes, _senders): (Vec<_>, Vec<_>) = (flooded.iter())
            .map(|&listener| accepted_on(listener, 8, clients))
            .unzip();
        for _ in flooded.len()..12 {
            assert!(taken_at_once(runtime, clients, 2));
        }
        for &listener in flooded {
            assert!(taken_at_once(runtime, clients, listener));
        }
        let first = runtime.generation;
        assert!(!taken_at_once(runtime, clients, 2));
        let cancel = AtomicBool::new(false);
        let deadline = Instant::now() + PATIENCE;
        while before.is_none() {
            assert!(Instant::now() < deadline, "never served");
            pump(runtime);
            start::accept_some(runtime, &lanes, &cancel).unwrap();
            let plain = |(at, peer): (&ConnectionGeneration, &Peer)| {
                (*at > first && peer.listener.0 == 2).then(|| at.get() - first.get() - 1)
            };
            before = runtime.peers.iter().find_map(plain);
            thread::sleep(Duration::from_millis(1));
        }
    });
    usize::try_from(before.expect("the plain client is served")).unwrap()
}

/// The room of a late connection goes to the newcomer it was taken for: a
/// client that waits for the last room of a full broker has the first that
/// comes, however many silent ones follow each other on another listener.
#[test]
fn a_room_goes_to_the_newcomer_it_was_taken_for() {
    assert_eq!(taken_before_a_plain_client(&[0]), 0);
}

/// The same beside two such listeners, with the last two rooms: at most one of
/// each comes before it. A bound, which already held when a client that took a
/// room went to the end of those that wait: that shut it out only when a single
/// other one waited, as in the test above.
#[test]
fn two_floods_do_not_keep_the_last_rooms_for_themselves() {
    let before = taken_before_a_plain_client(&[0, 1]);
    assert!(before <= 2, "behind {before} silent clients");
}

/// The lane of `listener` with `count` transports accepted, and its other end.
fn accepted_on(
    listener: u16,
    count: usize,
    clients: &mut Vec<TcpStream>,
) -> (
    start::Acceptor,
    std::sync::mpsc::SyncSender<start::Accepted>,
) {
    let (sender, accepted) = std::sync::mpsc::sync_channel(count);
    for _ in 0..count {
        let (client, server) = test_connection();
        clients.push(client);
        assert!(sender.send(Ok(server)).is_ok());
    }
    let mut acceptor = start::Acceptor::from_lane(accepted);
    acceptor.listener = crate::security::ListenerId(listener);
    (acceptor, sender)
}

/// What waits for the room of one listener stops its own lane only: a TLS
/// listener with `max_connections 2` holds one silent client, the next one
/// waits with those behind it, and the listener declared after it takes all of
/// its own in the same pass.
#[test]
fn a_lane_that_waits_for_room_stops_no_other() {
    with_runtime(128, |runtime, directory| {
        two_tls_listeners(runtime, directory);
        runtime.listeners[0].max_connections = Some(2);
        let mut clients = Vec::new();
        let (first, _first) = accepted_on(0, 8, &mut clients);
        let (second, _second) = accepted_on(1, 8, &mut clients);
        let cancel = AtomicBool::new(false);
        let drained = start::accept_some(runtime, &[first, second], &cancel).unwrap();
        assert_eq!(drained, Some(true));
        assert_eq!([0, 1].map(|n| runtime.listeners[n].open), [1, 8]);
        assert_eq!(runtime.newcomers.len(), 1);
    });
}

/// When all the lanes wait for the same thing, here the close credit, they
/// have it in turn: each time there is some for one connection, the lane after
/// the last that was served takes it.
#[test]
fn the_lanes_share_the_close_credit_in_turn() {
    with_runtime(128, |runtime, _directory| {
        runtime.listeners = [0, 1]
            .map(|id| {
                let mut listener = ListenerRuntime::single(None).remove(0);
                listener.id = crate::security::ListenerId(id);
                listener
            })
            .into();
        let mut clients = Vec::new();
        let (first, _first) = accepted_on(0, 4, &mut clients);
        let (second, _second) = accepted_on(1, 4, &mut clients);
        let acceptors = [first, second];
        let cancel = AtomicBool::new(false);
        let mut taken = Vec::new();
        for connections in 1..=4 {
            // Each connection owes two closing facts.
            runtime.limits.closing_inputs = 2 * connections;
            start::accept_some(runtime, &acceptors, &cancel).unwrap();
            taken.push([0, 1].map(|n| runtime.listeners[n].open));
        }
        assert_eq!(taken, [[1, 0], [1, 1], [2, 1], [2, 2]]);
    });
}

/// The rooms that come back on a full broker go to the lanes in turn, when
/// each has a client at each pass: a client refused is not one served.
#[test]
fn the_lanes_share_the_rooms_in_turn() {
    with_runtime(128, |runtime, _directory| {
        runtime.listeners = [0, 1]
            .map(|id| {
                let mut listener = ListenerRuntime::single(None).remove(0);
                listener.id = crate::security::ListenerId(id);
                listener
            })
            .into();
        let mut clients = Vec::new();
        let cancel = AtomicBool::new(false);
        let mut taken = Vec::new();
        for connections in 1..=4 {
            runtime.limits.connections = connections;
            let (first, _first) = accepted_on(0, 1, &mut clients);
            let (second, _second) = accepted_on(1, 1, &mut clients);
            start::accept_some(runtime, &[first, second], &cancel).unwrap();
            taken.push([0, 1].map(|n| runtime.listeners[n].open));
        }
        assert_eq!(taken, [[1, 0], [1, 1], [2, 1], [2, 2]]);
    });
}

/// A pass does not visit the connections whose TLS handshake is not over, which
/// wait for their client or for a place.
#[test]
fn a_connection_that_waits_is_not_visited_at_each_pass() {
    with_runtime(128, |runtime, directory| {
        two_tls_listeners(runtime, directory);
        let hello = client_hello();
        let _clients: Vec<_> = (0..5)
            .map(|n| {
                let (mut client, server) = test_connection();
                assert!(
                    runtime
                        .accept(crate::security::ListenerId(0), server)
                        .unwrap()
                );
                if n > 0 {
                    client.write_all(&hello).unwrap();
                }
                client
            })
            .collect();
        until(runtime, |r| {
            r.listeners[0].places.taken_and_waiting() == (2, 2) && r.pending_peers.is_empty()
        });
        for _ in 0..3 {
            pump(runtime);
            assert!(runtime.pending_peers.is_empty());
        }
    });
}

/// What a TLS client sends first.
fn client_hello() -> Vec<u8> {
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    let server = "127.0.0.1".try_into().unwrap();
    let mut client = rustls::ClientConnection::new(Arc::new(config), server).unwrap();
    let mut hello = Vec::new();
    client.write_tls(&mut hello).unwrap();
    hello
}
