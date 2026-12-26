//! The library entry refuses the experimental single-owner mode with TLS or
//! delivery shards, as the command line and the configuration file do, and
//! a run it serves leaves nothing on the caller's thread. A file of its
//! own: the mode is a process-wide selection.
#[path = "support/journal.rs"]
mod journal;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use mqttiumd::runtime::{Config, Limits, run};
use mqttiumd::security::TlsFiles;
use mqttiumd::writer::{Hooks, StorageMode};

fn config(dir: &std::path::Path, name: &str) -> Config {
    Config {
        db: dir.join(format!("{name}.sqlite")),
        require_existing_db: false,
        storage_mode: StorageMode::Volatile {
            snapshot_interval: None,
        },
        listeners: vec![mqttiumd::config::ParsedListener {
            port: 0,
            bind: mqttiumd::config::BindTo::Address("127.0.0.1".parse().unwrap()),
            transport: mqttiumd::config::ListenerTransport::Plain,
            security: mqttiumd::config::SecurityScope {
                allow_anonymous: Some(true),
                ..mqttiumd::config::SecurityScope::default()
            },
            versions: mqttiumd::codec::Versions::default(),
            max_connections: None,
            websocket: None,
        }],
        user: None,
        events: Some(dir.join(format!("{name}.jsonl"))),
        sinks: Vec::new(),
        event_level: mqttiumd::events::Level::Ops,
        limits: Limits::DEFAULT,
        hooks: Hooks::default(),
        delivery_shards: 0,
        settings: mqttiumd::settings::Settings::default(),
        auth: Vec::new(),
        access: None,
        reload: None,
        service_manager: Default::default(),
    }
}

#[test]
fn library_entry_refuses_single_owner_with_tls_or_delivery_shards() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "mqttiumd-single-owner-library-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    mqttiumd::net::configure_single_owner();
    assert!(mqttiumd::net::single_owner());

    let mut shards = config(&dir, "shards");
    shards.delivery_shards = 1;
    let refused = run(shards).expect_err("single-owner with delivery shards was accepted");
    assert_eq!(refused.code, "single_owner_unsupported");
    let journal = std::fs::read_to_string(dir.join("shards.jsonl")).unwrap();
    assert!(journal.contains("single_owner_unsupported"), "{journal}");

    let mut tls = config(&dir, "tls");
    tls.listeners[0].transport = mqttiumd::config::ListenerTransport::Pinned(TlsFiles {
        cert: dir.join("missing-cert"),
        key: dir.join("missing-key"),
        client_ca: dir.join("missing-ca"),
        identities: dir.join("missing-identities"),
    });
    let refused = run(tls).expect_err("single-owner with TLS was accepted");
    assert_eq!(refused.code, "single_owner_unsupported");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `timerfd` descriptors this process holds.
fn timer_descriptors() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| {
            std::fs::read_link(entry.path())
                .is_ok_and(|target| target.to_string_lossy() == "anon_inode:[timerfd]")
        })
        .count()
}

/// The address the run in `events` announced ready on.
fn ready_address(events: &std::path::Path, bound: Duration) -> SocketAddr {
    let deadline = Instant::now() + bound;
    loop {
        let text = journal::journal_file_text(events);
        if let Some(address) = text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|event| event["kind"] == "ready")
            .and_then(|event| event["details"]["address"].as_str().map(str::to_owned))
        {
            return address.parse().unwrap();
        }
        assert!(Instant::now() < deadline, "the run never announced ready");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// An MQTT 5 client whose session outlives its connection by an hour,
/// connected and then gone: the broker holds its session's expiry.
fn detach_a_session(address: SocketAddr) {
    let stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = vec![0, 4];
    body.extend_from_slice(b"MQTT");
    // Version 5, Clean Start, no Keep Alive; a Session Expiry Interval.
    body.extend_from_slice(&[5, 0x02, 0, 0, 5, 0x11]);
    body.extend_from_slice(&3600u32.to_be_bytes());
    body.extend_from_slice(&[0, 8]);
    body.extend_from_slice(b"detached");
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    (&stream).write_all(&packet).unwrap();
    let mut header = [0u8; 2];
    (&stream).read_exact(&mut header).unwrap();
    let mut connack = vec![0u8; usize::from(header[1])];
    (&stream).read_exact(&mut connack).unwrap();
    assert_eq!((header[0], connack[1]), (0x20, 0), "CONNACK");
}

/// Whether the calling thread blocks SIGINT, SIGTERM or SIGHUP.
fn blocks_a_stop_signal() -> bool {
    use nix::sys::signal::{SigSet, Signal};
    let mask = SigSet::thread_get_mask().unwrap();
    [Signal::SIGINT, Signal::SIGTERM, Signal::SIGHUP]
        .into_iter()
        .any(|signal| mask.contains(signal))
}

/// A library caller that keeps its thread after a single-owner run
/// returns keeps no boot-time timer: the timer a detached session's expiry
/// opened on the owner's loop is released before `run` returns. The run
/// leaves the caller's signal mask as it found it, and a SIGTERM sent to
/// the process, whichever of its threads takes it, stops the run cleanly.
#[test]
fn a_single_owner_run_releases_its_boot_timer_before_it_returns() {
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "mqttiumd-single-owner-boot-timer-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    mqttiumd::net::configure_single_owner();
    assert_eq!(timer_descriptors(), 0);
    let served = config(&dir, "served");
    let events = served.events.clone().unwrap();
    let runner = std::thread::spawn(move || {
        assert!(!blocks_a_stop_signal());
        let result = run(served);
        // The thread lives on, as a library caller's does.
        (
            result.map_err(|failure| failure.code),
            timer_descriptors(),
            blocks_a_stop_signal(),
        )
    });
    let address = ready_address(&events, Duration::from_secs(20));
    detach_a_session(address);
    let opened = Instant::now() + Duration::from_secs(10);
    while timer_descriptors() == 0 && Instant::now() < opened {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(timer_descriptors(), 1, "no boot-time timer was opened");
    let status = Command::new("kill")
        .args(["-TERM", &std::process::id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let (result, left, masked) = runner.join().unwrap();
    assert_eq!(result, Ok(()));
    assert!(!masked, "the run changed its caller's signal mask");
    assert_eq!(
        left, 0,
        "the boot-time timer outlived the run on its thread"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
