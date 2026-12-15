//! A refusal to start says why, alone: the command-line usage text follows
//! only an error of the command line itself, never a refusal that comes
//! from the configuration file, the store or a start-up check. Every one
//! exits with status 2.

use std::path::PathBuf;
use std::process::{Command, Output};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-start-refusals-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn start(args: &[&str]) -> (i32, String) {
    let Output { status, stderr, .. } = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(args)
        .output()
        .unwrap();
    (
        status.code().unwrap_or(-1),
        String::from_utf8_lossy(&stderr).into_owned(),
    )
}

/// A directive the broker does not run refuses the start from the
/// configuration file: the message names it, no usage text follows.
#[test]
fn a_configuration_refusal_prints_its_message_alone() {
    let dir = temp_dir("config");
    let conf = dir.join("bridge.conf");
    std::fs::write(
        &conf,
        "listener 0 127.0.0.1\nallow_anonymous true\nconnection upstream\naddress 127.0.0.1:1\n",
    )
    .unwrap();
    let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("configuration refused"), "{stderr}");
    assert!(stderr.contains("connection"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An access file that cannot be read refuses the start: the message
/// alone.
#[test]
fn an_unreadable_access_file_prints_its_message_alone() {
    let dir = temp_dir("acl");
    let conf = dir.join("acl.conf");
    std::fs::write(
        &conf,
        format!(
            "listener 0 127.0.0.1\nallow_anonymous true\nacl_file {}\n",
            dir.join("no-such-acl").display()
        ),
    )
    .unwrap();
    let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("no-such-acl"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store that must exist and does not refuses the start: the message
/// alone.
#[test]
fn a_store_refusal_prints_its_message_alone() {
    let dir = temp_dir("store");
    let missing = dir.join("missing.sqlite");
    let (code, stderr) = start(&[
        "--existing-db",
        missing.to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
    ]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("refused"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    assert!(!missing.exists(), "the refused store was created");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An error of the command line itself is followed by the usage text.
#[test]
fn a_command_line_error_prints_the_usage() {
    let (code, stderr) = start(&["--no-such-option", "x"]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("unknown or unavailable option"), "{stderr}");
    assert!(stderr.contains("usage: mqttiumd"), "{stderr}");
}
