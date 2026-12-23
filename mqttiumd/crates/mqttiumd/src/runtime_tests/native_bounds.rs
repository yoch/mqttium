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

/// `mqttiumd_tls_max_handshakes`: with the configured count (8) of TLS
/// handshakes in progress on a listener, the next transport of that
/// listener is held back, while another TLS listener still admits one;
/// the default (64) would admit it.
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
        // Two TLS listeners: the bound counts each apart.
        runtime.listeners = ListenerRuntime::single(Some(&security));
        let mut second = ListenerRuntime::single(Some(&security)).remove(0);
        second.id = crate::security::ListenerId(1);
        runtime.listeners.push(second);
        let (first, other) = (
            crate::security::ListenerId(0),
            crate::security::ListenerId(1),
        );
        runtime.limits.settings.tls_max_handshakes = 8;
        let mut clients = Vec::new();
        for _ in 0..8 {
            assert!(
                runtime.admits_handshake(first),
                "held back before the count"
            );
            let (generation, previous_client) = peer(runtime);
            drop(previous_client);
            let (client, server) = test_connection();
            // Silent clients: their handshakes stay in progress.
            let io = net::spawn_tls(
                server,
                security.tls.clone(),
                Some(security.policy.clone()),
                rustls::ProtocolVersion::TLSv1_3,
                PATIENCE,
                crate::net::TransportLimits::DEFAULT,
                runtime.clock.clone(),
                runtime.wake.clone(),
                Some((runtime.ready_peers.clone(), generation.get())),
                #[cfg(feature = "test-hooks")]
                (runtime.hooks.clone(), runtime.events.clone()),
            )
            .unwrap();
            runtime.accepted.watch(first, &io);
            let previous =
                std::mem::replace(&mut runtime.peers.get_mut(&generation).unwrap().io, io);
            previous.close();
            runtime.retiring.push(previous);
            clients.push(client);
        }
        assert!(
            !runtime.admits_handshake(first),
            "a ninth handshake admitted past the configured count"
        );
        assert!(
            runtime.admits_handshake(other),
            "the handshakes of one listener held another"
        );
        runtime.limits.settings.tls_max_handshakes = crate::security::MAX_UNAUTHENTICATED;
        assert!(runtime.admits_handshake(first));
    });
}

/// A TLS handshake on a socket of the test whose client stays silent: it
/// stays in progress until the patience ends.
fn silent_handshake(runtime: &Runtime<'_>, security: &Security) -> (net::Connection, TcpStream) {
    let (client, server) = test_connection();
    let io = net::spawn_tls(
        server,
        security.tls.clone(),
        Some(security.policy.clone()),
        rustls::ProtocolVersion::TLSv1_3,
        PATIENCE,
        crate::net::TransportLimits::DEFAULT,
        runtime.clock.clone(),
        runtime.wake.clone(),
        None,
        #[cfg(feature = "test-hooks")]
        (runtime.hooks.clone(), runtime.events.clone()),
    )
    .unwrap();
    (io, client)
}

/// `mqttiumd_tls_max_handshakes`: a retiring transport still in its
/// handshake counts against its own listener only, until its task ends. With
/// the budget minus one handshakes in progress on one listener and a retired
/// handshake of another, the first still admits one, and the retired one
/// still counts against its listener.
#[test]
fn a_retiring_handshake_counts_against_its_own_listener_only() {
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
        runtime.listeners = ListenerRuntime::single(Some(&security));
        let mut second = ListenerRuntime::single(Some(&security)).remove(0);
        second.id = crate::security::ListenerId(1);
        runtime.listeners.push(second);
        let (first, other) = (
            crate::security::ListenerId(0),
            crate::security::ListenerId(1),
        );
        runtime.limits.settings.tls_max_handshakes = 8;
        let mut clients = Vec::new();
        for _ in 0..7 {
            let (generation, previous_client) = peer(runtime);
            drop(previous_client);
            let (io, client) = silent_handshake(runtime, &security);
            let peer = runtime.peers.get_mut(&generation).unwrap();
            runtime.accepted.left(peer.listener);
            runtime.accepted.opened(other, &io);
            peer.listener = other;
            let previous = std::mem::replace(&mut peer.io, io);
            previous.close();
            runtime.retiring.push(previous);
            clients.push(client);
        }
        // A handshake of the first listener, retired while in progress.
        let (io, client) = silent_handshake(runtime, &security);
        clients.push(client);
        let (ended, end) = io.wire_pause().hold_finish();
        io.close();
        assert!(io.is_authenticating());
        runtime.accepted.watch(first, &io);
        runtime.retiring.push(io);
        assert!(
            runtime.admits_handshake(other),
            "a retiring handshake of one listener held another"
        );
        assert_eq!(
            runtime.handshakes(first),
            1,
            "the retiring handshake no longer counts against its listener"
        );
        assert_eq!(runtime.handshakes(other), 7);
        ended.recv_timeout(PATIENCE).unwrap();
        drop(end);
        let until = Instant::now() + PATIENCE;
        while runtime.handshakes(first) != 0 {
            assert!(Instant::now() < until, "an ended handshake still counts");
            thread::sleep(Duration::from_millis(1));
        }
    });
}
