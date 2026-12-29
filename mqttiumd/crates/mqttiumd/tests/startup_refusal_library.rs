//! A run refused before it serves journals its refusal: a store that must
//! exist and does not refuses the start, on the direct (volatile) store
//! and on the threaded one, and the journal, healthy, holds one refusal,
//! of the code the run returns.
#![cfg(target_os = "linux")]

use std::path::Path;

use mqttiumd::runtime::{Config, Limits, run};
use mqttiumd::stored_memory::StorageMode;
use mqttiumd::writer::Hooks;

fn config(dir: &Path, name: &str, storage_mode: StorageMode) -> Config {
    Config {
        db: dir.join(format!("{name}.sqlite")),
        require_existing_db: true,
        storage_mode,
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
        event_level: mqttiumd::events::Level::Audit,
        limits: Limits::DEFAULT,
        hooks: Hooks::default(),
        settings: mqttiumd::settings::Settings::default(),
        auth: Vec::new(),
        access: None,
        reload: None,
        service_manager: Default::default(),
    }
}

#[test]
fn a_store_that_must_exist_and_does_not_journals_the_refusal() {
    let dir = std::env::temp_dir().join(format!("mqttiumd-startup-refusal-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (name, mode) in [
        (
            "direct",
            StorageMode::Volatile {
                snapshot_interval: None,
            },
        ),
        ("threaded", StorageMode::Durable),
    ] {
        let config = config(&dir, name, mode);
        let events = config.events.clone().unwrap();
        let code = run(config).map_err(|failure| failure.code).unwrap_err();
        let journal = std::fs::read_to_string(&events).unwrap();
        let refusals: Vec<serde_json::Value> = journal
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|row| row["kind"] == "startup_or_runtime_refused")
            .collect();
        assert_eq!(refusals.len(), 1, "{name} ({code}): {journal}");
        assert_eq!(refusals[0]["details"]["code"], code, "{name}: {journal}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
