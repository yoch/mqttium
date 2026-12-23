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
        crate::writer::StorageMode::Durable,
        0,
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
        0,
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
/// default (5 s).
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
            runtime.credit_progress,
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

/// `mqttiumd_tls_max_handshakes`: each TLS listener has its own places. A
/// client past them waits, whatever the other listener has, until a
/// handshake of its own listener ends, here by the close of its connection.
#[test]
fn the_tls_max_handshakes_holds_back_the_next_handshake() {
    with_runtime(128, |runtime, directory| {
        let pki = directory.join("pki");
        let status = crate::child_spawns::output(
            std::process::Command::new("python3")
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../preview/demo-pki.py"))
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
