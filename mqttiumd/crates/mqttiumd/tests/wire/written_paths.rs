//! The files a run writes never take the place of another file: the
//! `pid_file` is written once the listeners are bound, so that a second
//! instance refused its port leaves the first one's file as it is, and it
//! may name no file the broker manages; the file is removed at the end of
//! the run only while it holds the run's own process identifier.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-written-paths-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn spawn(dir: &Path, args: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd")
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

/// The address of the readiness line of `child`, read within 20 s.
fn ready(child: &mut Child) -> Option<std::net::SocketAddr> {
    let stdout = child.stdout.take().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = sender.send(line);
        // Keeps reading: the start-up report follows the readiness line.
        let _ = std::io::copy(&mut reader, &mut std::io::sink());
    });
    let line = receiver.recv_timeout(Duration::from_secs(20)).ok()?;
    line.strip_prefix("mqttiumd ready ")?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

/// A start that must be refused: its exit status, `None` when the broker
/// was still serving after 10 s (it is then stopped), and its standard
/// error.
fn refused_start(dir: &Path, args: &[&str]) -> (Option<i32>, String) {
    let mut child = spawn(dir, args);
    let mut stderr = child.stderr.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        text
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        if Instant::now() >= deadline {
            stop(&mut child);
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    (code, reader.join().unwrap())
}

/// A second instance with the same `pid_file` and a port the first one
/// holds fails on its bind and never touches the file: the first instance's
/// identifier stays in it while it runs, and it is removed when that
/// instance stops.
#[test]
fn a_second_instance_refused_its_port_leaves_the_first_ones_pid_file() {
    let dir = temp_dir("second-instance");
    let pid_file = dir.join("m.pid");
    let conf = |port: u16| {
        format!(
            "listener {port} 127.0.0.1\nallow_anonymous true\nlog_dest none\npid_file {}\n",
            pid_file.display()
        )
    };
    std::fs::write(dir.join("first.conf"), conf(0)).unwrap();
    let mut first = spawn(&dir, &["-c", "first.conf"]);
    let address = ready(&mut first);
    let Some(address) = address else {
        stop(&mut first);
        panic!("the first instance did not start");
    };
    let first_pid = format!("{}\n", first.id());
    assert_eq!(
        std::fs::read_to_string(&pid_file).ok().as_deref(),
        Some(first_pid.as_str()),
        "the first instance's pid_file"
    );
    std::fs::write(dir.join("second.conf"), conf(address.port())).unwrap();
    let (code, stderr) = refused_start(&dir, &["-c", "second.conf"]);
    let after_second = std::fs::read_to_string(&pid_file).ok();
    let status = stop(&mut first);
    assert_eq!(code, Some(2), "the second instance: {stderr}");
    assert!(stderr.contains("listen_unavailable"), "{stderr}");
    assert_eq!(
        after_second.as_deref(),
        Some(first_pid.as_str()),
        "the second instance changed or removed the first one's pid_file"
    );
    assert!(status.success(), "the first instance's stop: {status}");
    assert!(!pid_file.exists(), "removed when the first instance stops");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `pid_file` naming a file the broker manages refuses the start before
/// anything is written: the store and its side files, the journal and its
/// previous segment, the password and access files, and a Mosquitto
/// database found where Mosquitto would read it. Each file is left as it
/// was.
#[test]
fn a_pid_file_naming_a_file_the_broker_manages_refuses_the_start() {
    let store = "persistence true\npersistence_location ./\nlog_dest none\n";
    let mut failures = Vec::new();
    for (name, file, body) in [
        ("store", "mqttiumd.sqlite", store.to_owned()),
        ("store-wal", "mqttiumd.sqlite-wal", store.to_owned()),
        ("store-log", "mqttiumd.sqlite.mlog", store.to_owned()),
        ("journal", "j.log", "log_dest file ./j.log\n".to_owned()),
        (
            "journal-previous",
            "j.log.previous",
            "log_dest file ./j.log\n".to_owned(),
        ),
        (
            "password-file",
            "passwords",
            "log_dest none\npassword_file ./passwords\n".to_owned(),
        ),
        (
            "access-file",
            "access",
            "log_dest none\nacl_file ./access\n".to_owned(),
        ),
        ("mosquitto-db", "mosquitto.db", store.to_owned()),
    ] {
        let dir = temp_dir(name);
        // The access file must parse; the others hold a sentinel.
        let sentinel: &[u8] = match name {
            "access-file" => b"topic readwrite #\n",
            "password-file" => b"",
            _ => b"\x00\xb5\x00sentinel: not the broker's to write",
        };
        std::fs::write(dir.join(file), sentinel).unwrap();
        std::fs::write(
            dir.join("m.conf"),
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\n{body}pid_file {}\n",
                dir.join(file).display()
            ),
        )
        .unwrap();
        let (code, stderr) = refused_start(&dir, &["-c", "m.conf"]);
        let after = std::fs::read(dir.join(file)).ok();
        if after.as_deref() != Some(sentinel) {
            failures.push(format!("{name}: {file} became {after:?}: {stderr}"));
        } else if code != Some(2) || !stderr.contains("pid_file_refused") || !stderr.contains(file)
        {
            failures.push(format!("{name}: exit {code:?}: {stderr}"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The journal (`log_dest file`) and the store the command line chooses
/// may take the name of no file the broker must leave as it is: a
/// Mosquitto database found where Mosquitto would read it, named as the
/// journal, as the journal's previous segment, or as the store by `--db`,
/// and an access file named as the journal. The start is refused before
/// anything is written, the message naming both, with the status of a
/// configuration that would be refused again, and the file is left as it was.
#[test]
fn a_journal_or_store_naming_a_file_the_broker_must_not_write_refuses_the_start() {
    let found = "persistence true\npersistence_location ./\n";
    let mut failures = Vec::new();
    for (name, file, body, args, code) in [
        (
            "journal-is-mosquitto-db",
            "mosquitto.db",
            format!("{found}log_dest file ./mosquitto.db\n"),
            &[][..],
            "events_db_path_collision",
        ),
        (
            "journal-previous-is-mosquitto-db",
            "j.log.previous",
            format!("{found}persistence_file j.log.previous\nlog_dest file ./j.log\n"),
            &[][..],
            "events_db_path_collision",
        ),
        (
            "journal-is-access-file",
            "access",
            "acl_file ./access\nlog_dest file ./access\n".to_owned(),
            &[][..],
            "events_db_path_collision",
        ),
        (
            "store-is-mosquitto-db",
            "mosquitto.db",
            format!("{found}log_dest none\n"),
            &["--db", "mosquitto.db"][..],
            "store_path_collision",
        ),
    ] {
        let dir = temp_dir(name);
        let sentinel: &[u8] = if name == "journal-is-access-file" {
            b"topic readwrite #\n"
        } else {
            b"\x00\xb5\x00mosquitto db fixture"
        };
        std::fs::write(dir.join(file), sentinel).unwrap();
        // A journal of an earlier run: opening the journal rotates it.
        std::fs::write(dir.join("j.log"), b"{}\n").unwrap();
        std::fs::write(
            dir.join("m.conf"),
            format!("listener 0 127.0.0.1\nallow_anonymous true\n{body}"),
        )
        .unwrap();
        let mut command = vec!["-c", "m.conf"];
        command.extend_from_slice(args);
        let (exit, stderr) = refused_start(&dir, &command);
        let after = std::fs::read(dir.join(file)).ok();
        if after.as_deref() != Some(sentinel) {
            failures.push(format!("{name}: {file} became {after:?}: {stderr}"));
        } else if exit != Some(78) || !stderr.contains(code) || !stderr.contains(file) {
            failures.push(format!("{name}: exit {exit:?}: {stderr}"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
