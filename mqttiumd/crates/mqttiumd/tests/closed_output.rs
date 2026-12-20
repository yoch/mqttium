//! A start-up stream that cannot be written never stops the broker: the
//! readiness line, the start-up report and the warnings are written to
//! standard output and standard error when they can be, and a write that
//! fails is ignored. Started with either stream closed, or a pipe nobody
//! reads any more, the broker starts and serves.
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-closed-output-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The write end of a pipe whose read end is already closed.
fn pipe_nobody_reads() -> OwnedFd {
    let (read, write) = nix::unistd::pipe().unwrap();
    drop(read);
    write
}

/// The address of the journal's `ready` record, within 20 s; `None` when
/// the broker exits first or never announces it.
fn ready(child: &mut Child, journal: &Path) -> Option<SocketAddr> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let text = journal::journal_file_text(journal);
        for line in text.lines() {
            let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
                continue;
            };
            if record["kind"] == "ready" {
                return record["details"]["address"].as_str()?.parse().ok();
            }
        }
        if child.try_wait().unwrap().is_some() {
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    None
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

/// Standard output, standard error, or both, closed (`>&-`) or a pipe
/// nobody reads: the broker starts, answers a CONNECT, and stops cleanly.
#[test]
fn a_start_up_stream_that_cannot_be_written_never_stops_the_broker() {
    for (name, out_closed, err_closed, shell) in [
        ("stdout-pipe", true, false, false),
        ("stderr-pipe", false, true, false),
        ("both-pipes", true, true, false),
        ("stdout-closed", true, false, true),
        ("both-closed", true, true, true),
    ] {
        let dir = temp_dir(name);
        let journal = dir.join("events.jsonl");
        let args = [
            "--db",
            "s.sqlite",
            "--events",
            "events.jsonl",
            "--listen",
            "127.0.0.1:0",
        ];
        let mut command = if shell {
            // The shell closes the descriptors before the broker starts.
            let redirect = match (out_closed, err_closed) {
                (true, true) => ">&- 2>&-",
                _ => ">&-",
            };
            let mut command = Command::new("sh");
            command
                .arg("-c")
                .arg(format!("exec \"$0\" \"$@\" {redirect}"))
                .arg(env!("CARGO_BIN_EXE_mqttiumd"))
                .args(args);
            command
        } else {
            let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
            command.args(args);
            if out_closed {
                command.stdout(Stdio::from(pipe_nobody_reads()));
            } else {
                command.stdout(Stdio::null());
            }
            if err_closed {
                command.stderr(Stdio::from(pipe_nobody_reads()));
            } else {
                command.stderr(Stdio::null());
            }
            command
        };
        let mut child = command
            .current_dir(&dir)
            .stdin(Stdio::null())
            .spawn()
            .expect("spawn mqttiumd");
        let Some(address) = ready(&mut child, &journal) else {
            let status = stop(&mut child);
            panic!("{name}: the broker did not start: {status}");
        };
        let mut stream = TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .write_all(b"\x10\x0e\x00\x04MQTT\x04\x02\x00\x3c\x00\x02id")
            .unwrap();
        let mut connack = [0u8; 4];
        stream.read_exact(&mut connack).unwrap();
        assert_eq!(connack, [0x20, 0x02, 0x00, 0x00], "{name}: CONNACK");
        drop(stream);
        let status = stop(&mut child);
        assert!(status.success(), "{name}: the stop: {status}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
