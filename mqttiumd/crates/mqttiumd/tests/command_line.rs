//! The options of Mosquitto's command line, on the executable.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

fn broker(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
    command.args(args).stdin(Stdio::null());
    command
}

fn temp_dir(name: &str) -> PathBuf {
    let name = format!("mqttiumd-command-line-{name}-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn stop(pid: i32) {
    let pid = nix::unistd::Pid::from_raw(pid);
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM).expect("the broker lives");
}

/// `-h` and `--version` answer on standard output and `--test-config` on
/// standard error, all with status 0; a file that is wrong has the status of
/// any refused start.
#[test]
fn the_options_that_start_nothing() {
    let dir = temp_dir("nothing");
    let (right, wrong) = (dir.join("right.conf"), dir.join("wrong.conf"));
    std::fs::write(&right, "listener 1883\nallow_anonymous true\n").unwrap();
    std::fs::write(&wrong, "listener 1883\nno_such_line 1\n").unwrap();
    let said = |args: &[&str]| {
        let Output {
            status,
            stdout,
            stderr,
        } = broker(args).output().unwrap();
        let text = |bytes| String::from_utf8(bytes).unwrap();
        (status.success(), text(stdout), text(stderr))
    };
    for help in ["-h", "--help"] {
        let (ok, out, err) = said(&[help]);
        assert!(
            ok && out.starts_with("usage: mqttiumd") && err.is_empty(),
            "{out}{err}"
        );
    }
    let (ok, out, _) = said(&["--version"]);
    assert!(
        ok && out == format!("mqttiumd version {}\n", env!("CARGO_PKG_VERSION")),
        "{out}"
    );
    let (ok, _, err) = said(&["-c", right.to_str().unwrap(), "--test-config"]);
    assert!(ok && err.contains("Configuration file is OK."), "{err}");
    let (ok, _, err) = said(&["--config-file", wrong.to_str().unwrap(), "--test-config"]);
    assert!(!ok && err.contains("no_such_line"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a file, `-p` names the port on this machine, and `-q` keeps the
/// journal silent whatever `-v` asks.
#[test]
fn without_a_file_the_port_is_served_on_this_machine_and_quietly() {
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    let mut child = broker(&["-v", "-q", "-p", &port.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert!(ready.contains(&format!("127.0.0.1:{port}")), "{ready}");
    TcpStream::connect(("127.0.0.1", port)).expect("served");
    stop(i32::try_from(child.id()).unwrap());
    let mut said = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    assert!(child.wait().unwrap().success(), "{said}");
    let runs = "no configuration file: only this machine is served";
    assert!(said.contains(runs) && !said.contains('{'), "{said}");
}

/// `-d`: the command ends at once with status 0, and the broker serves
/// without it, reached by its journal and its `pid_file`.
#[test]
fn in_the_background_the_broker_outlives_its_command() {
    let dir = temp_dir("daemon");
    let (conf, pid_file, log) = (dir.join("b.conf"), dir.join("b.pid"), dir.join("b.jsonl"));
    std::fs::write(
        &conf,
        format!(
            "listener 1883 127.0.0.1\nallow_anonymous true\npid_file {}\nlog_dest file {}\n",
            pid_file.display(),
            log.display()
        ),
    )
    .unwrap();
    let args = [
        "-c",
        conf.to_str().unwrap(),
        "-d",
        "--listen",
        "127.0.0.1:0",
    ];
    let command = broker(&args).output().unwrap();
    assert!(command.status.success(), "{command:?}");

    let deadline = Instant::now() + WAIT;
    let ready = loop {
        let ready = journal::journal_file_text(&log)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|record| record["kind"] == "ready");
        if let Some(ready) = ready {
            break ready;
        }
        assert!(Instant::now() < deadline, "the broker is not ready");
        std::thread::sleep(Duration::from_millis(10));
    };
    let address = ready["details"]["address"].as_str().expect("its address");
    let _client = TcpStream::connect(address.parse::<SocketAddr>().unwrap()).expect("served");
    let pid = std::fs::read_to_string(&pid_file).unwrap();
    stop(pid.trim().parse().unwrap());
    // It removes the file as it ends.
    while pid_file.exists() {
        assert!(Instant::now() < deadline, "the broker does not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = std::fs::remove_dir_all(&dir);
}
