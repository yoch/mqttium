//! What the executable tells the service manager that started it (systemd,
//! a unit of `Type=notify`), and what a second signal changes to its stop.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;

const WAIT: Duration = Duration::from_secs(20);

/// Starts the broker with `NOTIFY_SOCKET=name`, sends it two SIGTERM once it
/// is ready, and returns what `manager` received.
fn started_and_stopped(label: &str, name: &str, manager: &UnixDatagram) -> Vec<String> {
    let directory =
        std::env::temp_dir().join(format!("mqttiumd-manager-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let events = directory.join("events.jsonl");
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .env("NOTIFY_SOCKET", name)
        .arg("--db")
        .arg(directory.join("store.sqlite"))
        .args(["--listen", "127.0.0.1:0", "--events"])
        .arg(&events)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert!(ready.starts_with("mqttiumd ready "), "{ready:?}");
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
    for _ in 0..2 {
        nix::sys::signal::kill(pid, Signal::SIGTERM).unwrap();
    }
    let deadline = Instant::now() + WAIT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the broker did not end");
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(status.success(), "{status}");
    let last = journal::journal_file_text(&events)
        .lines()
        .last()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .unwrap();
    assert_eq!(last["kind"], "stopped");
    manager.set_nonblocking(true).unwrap();
    let mut messages = Vec::new();
    let mut buffer = [0; 256];
    while let Ok(length) = manager.recv(&mut buffer) {
        messages.push(String::from_utf8(buffer[..length].to_vec()).unwrap());
    }
    std::fs::remove_dir_all(&directory).unwrap();
    messages
}

/// Ready once, then stopping once, and around them that it still advances:
/// what `systemd` needs to never kill a start or a stop that does.
fn says_all(messages: &[String]) {
    let said: Vec<_> = messages
        .iter()
        .filter(|message| !message.starts_with("EXTEND_TIMEOUT_USEC="))
        .collect();
    assert_eq!(said, ["READY=1", "STOPPING=1"], "{messages:?}");
    let at = |what: &str| messages.iter().position(|message| message == what).unwrap();
    assert!(at("READY=1") > 0, "the start advanced: {messages:?}");
}

#[test]
fn the_manager_is_told_of_the_start_and_of_the_stop_at_a_path() {
    let path = std::env::temp_dir().join(format!("mqttiumd-notify-exe-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let manager = UnixDatagram::bind(&path).unwrap();
    let messages = started_and_stopped("path", path.to_str().unwrap(), &manager);
    std::fs::remove_file(&path).unwrap();
    says_all(&messages);
}

#[test]
fn the_manager_is_told_at_an_abstract_address() {
    let name = format!("mqttiumd-notify-exe-{}", std::process::id());
    let manager = UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(&name).unwrap()).unwrap();
    says_all(&started_and_stopped(
        "abstract",
        &format!("@{name}"),
        &manager,
    ));
}
