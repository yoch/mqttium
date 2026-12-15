//! The store's files are private to the user the broker runs as: every file
//! a fresh store creates (the database, its write-ahead and shared-memory
//! files, the log store's segments and images, the writer's lock) has mode
//! 0600, whatever the umask, in each storage mode. An existing file's mode
//! is never changed silently: one that others can read is named by a
//! start-up warning and left as it is.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-store-modes-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Starts the broker on the store `db` in `mode`; returns it and its
/// address once ready.
fn start(db: &Path, mode: &[&str]) -> (Child, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["--db", db.to_str().unwrap(), "--listen", "127.0.0.1:0"])
        .args(mode)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let addr = line
        .strip_prefix("mqttiumd ready ")
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|text| text.parse().ok());
    let Some(addr) = addr else {
        let _ = child.kill();
        let _ = child.wait();
        let mut stderr = String::new();
        let _ = child.stderr.take().unwrap().read_to_string(&mut stderr);
        panic!("readiness: {line:?}\n{stderr}");
    };
    std::thread::spawn(move || {
        let mut sink = Vec::new();
        let _ = reader.read_to_end(&mut sink);
    });
    (child, addr)
}

/// A session kept and a retained QoS 1 message: the store writes.
fn write_something(addr: SocketAddr) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    // CONNECT 3.1.1, Clean Session 0, ClientID "m".
    stream
        .write_all(&[
            0x10, 13, 0, 4, b'M', b'Q', b'T', b'T', 4, 0, 0, 60, 0, 1, b'm',
        ])
        .unwrap();
    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).unwrap();
    assert_eq!(connack[3], 0, "{connack:?}");
    // PUBLISH QoS 1, retained, "t", packet identifier 1, payload "x".
    stream
        .write_all(&[0x33, 6, 0, 1, b't', 0, 1, b'x'])
        .unwrap();
    let mut puback = [0u8; 4];
    stream.read_exact(&mut puback).unwrap();
    assert_eq!(puback[0], 0x40, "{puback:?}");
}

/// Stops the broker with SIGINT (a volatile store saves its image) and
/// returns its standard error.
fn stop(mut child: Child) -> String {
    let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
    let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT);
    let deadline = Instant::now() + Duration::from_secs(10);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the broker did not stop after SIGINT");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    stderr
}

/// Every regular file under `dir`, with its permission bits.
fn modes(dir: &Path) -> Vec<(PathBuf, u32)> {
    let mut out = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let meta = std::fs::symlink_metadata(entry.path()).unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            } else if meta.is_file() {
                out.push((entry.path(), meta.permissions().mode() & 0o7777));
            }
        }
    }
    out
}

/// A fresh store in each storage mode: every file it creates is 0600,
/// read while the broker runs (the write-ahead and shared-memory files
/// exist) and after it stopped.
#[test]
fn a_fresh_store_creates_its_files_private() {
    for (name, mode) in [
        ("durable", &["--storage-mode", "durable"][..]),
        ("log", &["--storage-mode", "log"][..]),
        (
            "volatile",
            &["--storage-mode", "volatile", "--snapshot-interval", "1"][..],
        ),
    ] {
        let dir = temp_dir(name);
        let (child, addr) = start(&dir.join("s.sqlite"), mode);
        write_something(addr);
        let running = modes(&dir);
        let stderr = stop(child);
        let stopped = modes(&dir);
        assert!(
            stopped.iter().any(|(path, _)| path.ends_with("s.sqlite")),
            "{name}: {stopped:?}"
        );
        for (path, bits) in running.iter().chain(&stopped) {
            assert_eq!(format!("{bits:04o}"), "0600", "{name}: {}", path.display());
        }
        assert!(!stderr.contains("world readable"), "{name}: {stderr}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// An existing store file that others can read is named by a start-up
/// warning and keeps its mode, in each storage mode.
#[test]
fn an_existing_store_file_readable_by_others_is_warned_of_and_kept() {
    for (name, mode) in [
        ("durable-existing", &["--storage-mode", "durable"][..]),
        ("log-existing", &["--storage-mode", "log"][..]),
    ] {
        let dir = temp_dir(name);
        let db = dir.join("s.sqlite");
        let (child, addr) = start(&db, mode);
        write_something(addr);
        stop(child);
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
        let (child, _) = start(&db, mode);
        let stderr = stop(child);
        let warned: Vec<&str> = stderr
            .lines()
            .filter(|line| line.contains("world readable"))
            .collect();
        assert_eq!(warned.len(), 1, "{name}: {stderr}");
        assert!(
            warned[0].contains(&db.display().to_string()),
            "{name}: {stderr}"
        );
        assert!(warned[0].contains("0644"), "{name}: {stderr}");
        let bits = std::fs::metadata(&db).unwrap().permissions().mode() & 0o7777;
        assert_eq!(
            format!("{bits:04o}"),
            "0644",
            "{name}: the mode was changed"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
