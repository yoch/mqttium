//! The word to the watchdog of the service manager (`ServiceManager::alive`):
//! an idle broker wakes to say it, and the long work of its own thread, the
//! periodic image, says it at its steps.
use super::scalar_waits::*;
use super::*;
use std::os::unix::net::UnixDatagram;

/// A manager that waits for `watchdog`, and the socket it listens on.
fn manager(directory: &Path, watchdog: Duration) -> (ServiceManager, UnixDatagram) {
    let path = directory.join("notify");
    let listening = UnixDatagram::bind(&path).unwrap();
    listening.set_nonblocking(true).unwrap();
    let manager = ServiceManager::at(path.as_os_str(), Some(watchdog));
    (manager, listening)
}

/// How many times the manager was told that the broker is alive.
fn alive(listening: &UnixDatagram) -> usize {
    let mut words = 0;
    let mut buffer = [0; 64];
    while let Ok(length) = listening.recv(&mut buffer) {
        words += usize::from(&buffer[..length] == b"WATCHDOG=1");
    }
    words
}

#[test]
fn an_idle_broker_wakes_only_to_say_that_it_is_alive() {
    with_runtime(128, |runtime, directory| {
        let _uncapped = Uncapped::on();
        let _skips = SkipsEmptySweeps::on();
        let clock = crate::mono::Frozen::at(Instant::now());
        rest(runtime, &clock);
        let every = Duration::from_secs(90);
        let (manager, listening) = manager(directory, 2 * every);
        runtime.serves(&manager);
        for _ in 0..3 {
            assert_eq!(alive(&listening), 1);
            assert_eq!(
                runtime.wait_bound(clock.now()),
                Some(clock.now() + every),
                "the wait ends when the word is owed"
            );
            clock.advance(every - Duration::from_millis(1));
            runtime.turn_at(clock.now()).unwrap();
            assert_eq!(alive(&listening), 0, "a pass before it says nothing");
            clock.advance(Duration::from_millis(1));
            runtime.turn_at(clock.now()).unwrap();
        }
    });
}

#[test]
fn a_long_image_says_that_the_broker_is_alive() {
    let directory = Directory::new();
    let interval = Duration::from_secs(1);
    let (mut direct, _) = DirectWriter::open(
        &mqttiumd_store_api::progress::Progress::default(),
        directory.0.join("store.sqlite"),
        Events::open(&directory.0.join("events.jsonl")).unwrap(),
        Hooks::default(),
        Arc::default(),
        None,
        false,
        crate::stored_memory::StorageMode::Volatile {
            snapshot_interval: Some(interval),
        },
        crate::writer::limits(crate::writer::STORED_BYTES).into(),
        crate::session_time::ClockStart::DEFAULT,
    )
    .unwrap();
    // So short a time that every step says it.
    let (manager, listening) = manager(&directory.0, Duration::from_nanos(2));
    direct.manager = manager;
    for n in 0..200 {
        direct
            .admin_for_test(mqttiumd_store_api::AdminCommand::CreateSession {
                client_id: format!("session-{n:05}").into_bytes(),
            })
            .unwrap();
    }
    assert_eq!(alive(&listening), 0);
    direct.maybe_periodic_snapshot(Instant::now() + 2 * interval);
    let words = alive(&listening);
    assert!(words > 1, "{words} during an image of 200 sessions");
}
