//! A store the command line names (`--db`, `--existing-db`) is the durable
//! store and takes precedence over the file's `persistence` line, whatever
//! that line says or whether it is there: a session survives a restart.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-store-options-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn stop(child: &mut Child) -> std::process::ExitStatus {
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
    let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            return child.wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A broker started with `args` in `dir`, and the address of its
/// readiness line; its standard error when it does not start.
fn start(dir: &Path, args: &[&str]) -> Result<(Child, SocketAddr), String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd");
    let stdout = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = sender.send(line);
        let _ = std::io::copy(&mut reader, &mut std::io::sink());
    });
    let address = receiver
        .recv_timeout(Duration::from_secs(20))
        .ok()
        .and_then(|line| {
            line.strip_prefix("mqttiumd ready ")?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        });
    match address {
        Some(address) => Ok((child, address)),
        None => {
            stop(&mut child);
            let mut stderr = String::new();
            let _ = child.stderr.take().unwrap().read_to_string(&mut stderr);
            Err(stderr)
        }
    }
}

/// An MQTT 3.1.1 CONNECT of `keeper` without Clean Session: whether the
/// CONNACK says a session was present.
fn connect_keeper(address: SocketAddr) -> (TcpStream, bool) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(b"\x10\x12\x00\x04MQTT\x04\x00\x00\x3c\x00\x06keeper")
        .unwrap();
    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).unwrap();
    assert_eq!(connack[0], 0x20, "CONNACK");
    assert_eq!(connack[3], 0, "accepted");
    (stream, connack[2] & 1 == 1)
}

/// The session of `keeper` subscribed to `t` at QoS 1, then disconnected.
fn leave_a_session(address: SocketAddr) {
    let (mut stream, _) = connect_keeper(address);
    stream.write_all(b"\x82\x06\x00\x01\x00\x01t\x01").unwrap();
    let mut suback = [0u8; 5];
    stream.read_exact(&mut suback).unwrap();
    assert_eq!(suback, [0x90, 0x03, 0x00, 0x01, 0x01], "SUBACK");
    stream.write_all(&[0xe0, 0x00]).unwrap();
    // The broker closes the connection after DISCONNECT.
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest);
}

/// The three forms of the file's `persistence` (none, `true`, `false`)
/// with each store option of the command line: the store the option names
/// keeps the session across a restart.
#[test]
fn a_store_the_command_line_names_keeps_sessions_whatever_the_file_says() {
    let mut failures = Vec::new();
    for (persistence, line) in [
        ("absent", ""),
        ("true", "persistence true\n"),
        ("false", "persistence false\n"),
    ] {
        for option in ["--db", "--existing-db"] {
            let name = format!("{persistence}{option}");
            let dir = temp_dir(&name);
            std::fs::write(
                dir.join("m.conf"),
                format!("listener 0 127.0.0.1\nallow_anonymous true\nlog_dest none\n{line}"),
            )
            .unwrap();
            if option == "--existing-db" {
                // An existing native store, made by a run without a file.
                let (mut seed, _) = start(&dir, &["--db", "s.sqlite", "--listen", "127.0.0.1:0"])
                    .unwrap_or_else(|stderr| panic!("{name}: the seed run: {stderr}"));
                assert!(stop(&mut seed).success(), "{name}: the seed run's stop");
            }
            let args = ["-c", "m.conf", option, "s.sqlite"];
            let (mut first, address) = match start(&dir, &args) {
                Ok(started) => started,
                Err(stderr) => {
                    failures.push(format!("{name}: did not start: {stderr}"));
                    continue;
                }
            };
            leave_a_session(address);
            assert!(stop(&mut first).success(), "{name}: the first run's stop");
            let (mut second, address) = match start(&dir, &args) {
                Ok(started) => started,
                Err(stderr) => {
                    failures.push(format!("{name}: did not restart: {stderr}"));
                    continue;
                }
            };
            let (stream, present) = connect_keeper(address);
            drop(stream);
            stop(&mut second);
            if !present {
                failures.push(format!("{name}: the session did not survive the restart"));
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
