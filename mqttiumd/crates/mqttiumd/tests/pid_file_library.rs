//! `pid_file` belongs to the run: `run` writes it after the privilege drop,
//! as the user the broker runs as, and removes it when it returns; a path
//! that user cannot write refuses to start. A file of its own: a SIGTERM
//! to the process stops the run it serves.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use mqttiumd::runtime::{Config, Limits, run};
use mqttiumd::stored_memory::StorageMode;
use mqttiumd::writer::Hooks;

fn config(dir: &Path, name: &str, pid_file: PathBuf) -> Config {
    Config {
        db: dir.join(format!("{name}.sqlite")),
        require_existing_db: false,
        storage_mode: StorageMode::Volatile {
            snapshot_interval: None,
        },
        listeners: vec![mqttiumd::security::ParsedListener {
            port: 0,
            bind: mqttiumd::security::BindTo::Address("127.0.0.1".parse().unwrap()),
            transport: mqttiumd::security::ListenerTransport::Plain,
            security: mqttiumd::security::SecurityScope {
                allow_anonymous: Some(true),
                ..mqttiumd::security::SecurityScope::default()
            },
            versions: mqttiumd::codec::Versions::default(),
            max_connections: None,
            websocket: None,
            max_topic_alias: None,
        }],
        user: None,
        events: Some(dir.join(format!("{name}.jsonl"))),
        sinks: Vec::new(),
        event_level: mqttiumd::events::Level::Ops,
        limits: Limits::DEFAULT,
        hooks: Hooks::default(),
        settings: mqttiumd::settings::Settings {
            pid_file: Some(pid_file),
            ..mqttiumd::settings::Settings::default()
        },
        auth: Vec::new(),
        access: None,
        reload: None,
        service_manager: Default::default(),
    }
}

fn ready(events: &Path) -> bool {
    journal::journal_file_text(events).contains("\"ready\"")
}

fn stop_the_run() {
    let status = Command::new("kill")
        .args(["-TERM", &std::process::id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

/// While the library run serves, its `pid_file` holds this process's
/// identifier; it is gone once `run` returns. A directory the run cannot
/// write refuses to start.
#[test]
fn a_library_run_writes_its_pid_file_and_removes_it() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-pid-library-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let pid_path = dir.join("m.pid");
    let served = config(&dir, "served", pid_path.clone());
    let events = served.events.clone().unwrap();
    let runner = std::thread::spawn(move || run(served).map_err(|failure| failure.code));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ready(&events) && !runner.is_finished() {
        assert!(Instant::now() < deadline, "the run never announced ready");
        std::thread::sleep(Duration::from_millis(10));
    }
    let written = std::fs::read_to_string(&pid_path);
    stop_the_run();
    assert_eq!(runner.join().unwrap(), Ok(()));
    assert_eq!(
        written.ok(),
        Some(format!("{}\n", std::process::id())),
        "the run did not write its pid_file"
    );
    assert!(!pid_path.exists(), "removed when the run returns");

    let unwritable = dir.join("missing-dir").join("m.pid");
    let refused = config(&dir, "refused", unwritable);
    let events = refused.events.clone().unwrap();
    let runner = std::thread::spawn(move || run(refused).map_err(|failure| failure.code));
    let deadline = Instant::now() + Duration::from_secs(20);
    while !runner.is_finished() {
        if ready(&events) || Instant::now() >= deadline {
            stop_the_run();
            let _ = runner.join();
            panic!("a pid_file that cannot be written did not refuse the run");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(runner.join().unwrap(), Err("pid_file_refused"));
    assert!(!ready(&events));
    let _ = std::fs::remove_dir_all(&dir);
}
