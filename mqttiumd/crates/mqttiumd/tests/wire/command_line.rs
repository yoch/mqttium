//! The options of Mosquitto's command line, on the executable.
#![cfg(target_os = "linux")]
use crate::journal;

use std::io::{BufRead, BufReader, Read, Write};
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

fn send(pid: i32, signal: nix::sys::signal::Signal) {
    let pid = nix::unistd::Pid::from_raw(pid);
    nix::sys::signal::kill(pid, signal).expect("the broker lives");
}

fn stop(pid: i32) {
    send(pid, nix::sys::signal::Signal::SIGTERM);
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
        assert!(
            out.contains("default 19% of the memory; 25% of the file system"),
            "{out}"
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

/// The ports of two `-p` beside a file that names no listener: a reload, of the
/// same file or of another, leaves both with the rules of the file.
#[test]
fn a_reload_keeps_every_port_of_the_command_line() {
    let dir = temp_dir("ports");
    let (conf, log) = (dir.join("b.conf"), dir.join("b.jsonl"));
    let write = |anonymous: bool| {
        let journal = log.display();
        let lines = format!("allow_anonymous {anonymous}\nlog_dest file {journal}\n");
        std::fs::write(&conf, lines).unwrap();
    };
    write(true);
    let free = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let ports = free.map(|socket| socket.local_addr().unwrap().port());
    let [one, other] = ports.map(|port| port.to_string());
    let args = ["-c", conf.to_str().unwrap(), "-p", &one, "-p", &other];
    let mut child = broker(&args).stdout(Stdio::piped()).spawn().unwrap();
    let pid = i32::try_from(child.id()).unwrap();
    let mut ready = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut ready)
        .unwrap();
    // The return code that an anonymous client of MQTT 3.1.1 has.
    let connects = |port: u16| {
        let mut client = TcpStream::connect(("127.0.0.1", port)).expect("served");
        client.set_read_timeout(Some(WAIT)).unwrap();
        let connect = b"\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00";
        client.write_all(connect).unwrap();
        let mut answer = [0; 4];
        client.read_exact(&mut answer).expect("a CONNACK");
        answer[3]
    };
    assert_eq!(ports.map(connects), [0, 0]);
    for (reloads, anonymous, code) in [(1, true, 0), (2, false, 5), (3, true, 0)] {
        write(anonymous);
        send(pid, nix::sys::signal::Signal::SIGHUP);
        let deadline = Instant::now() + WAIT;
        while journal::journal_file_text(&log)
            .matches("policy_reload_completed")
            .count()
            < reloads
        {
            assert!(
                Instant::now() < deadline,
                "reload {reloads} is not complete"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(ports.map(connects), [code, code], "reload {reloads}");
    }
    stop(pid);
    assert!(child.wait().unwrap().success());
    let _ = std::fs::remove_dir_all(&dir);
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
    // A journal kept after an upgrade says which version wrote each run.
    let starting = journal::journal_file_text(&log)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|record| record["kind"] == "starting")
        .expect("a run says that it starts");
    assert_eq!(starting["details"]["version"], env!("CARGO_PKG_VERSION"));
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
