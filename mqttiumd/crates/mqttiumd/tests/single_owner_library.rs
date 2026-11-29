//! The library entry refuses the experimental single-owner mode with TLS or
//! delivery shards, as the command line and the configuration file do. A
//! file of its own: the mode is a process-wide selection.

use std::path::PathBuf;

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
        listen: "127.0.0.1:0".parse().unwrap(),
        events: dir.join(format!("{name}.jsonl")),
        event_level: mqttiumd::events::Level::Ops,
        limits: Limits::DEFAULT,
        hooks: Hooks::default(),
        tls: None,
        delivery_shards: 0,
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
    tls.tls = Some(TlsFiles {
        cert: dir.join("missing-cert"),
        key: dir.join("missing-key"),
        client_ca: dir.join("missing-ca"),
        identities: dir.join("missing-identities"),
    });
    let refused = run(tls).expect_err("single-owner with TLS was accepted");
    assert_eq!(refused.code, "single_owner_unsupported");
    let _ = std::fs::remove_dir_all(&dir);
}
