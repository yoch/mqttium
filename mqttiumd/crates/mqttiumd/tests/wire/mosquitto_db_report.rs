//! A Mosquitto database found where Mosquitto would read it is reported as
//! it is: not read, nothing imported from it. The report promises nothing
//! about the broker's own store, whose content is recovered as usual.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-mosquitto-db-report-{name}-{}",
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

/// A broker started from `m.conf` in `dir`, and the address of its
/// readiness line.
fn start(dir: &Path) -> (Child, SocketAddr) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .current_dir(dir)
        .args(["-c", "m.conf"])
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
    let line = receiver
        .recv_timeout(Duration::from_secs(20))
        .unwrap_or_default();
    let address = line
        .strip_prefix("mqttiumd ready ")
        .and_then(|rest| rest.split_whitespace().next()?.parse().ok());
    let Some(address) = address else {
        stop(&mut child);
        panic!("the broker did not start: {line:?}");
    };
    (child, address)
}

fn client(address: SocketAddr, id: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = b"\x00\x04MQTT\x04\x02\x00\x3c".to_vec();
    body.extend_from_slice(&u16::try_from(id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(id.as_bytes());
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    let mut connack = [0u8; 4];
    stream.read_exact(&mut connack).unwrap();
    assert_eq!(connack, [0x20, 0x02, 0x00, 0x00], "CONNACK");
    stream
}

/// Beside a native store that holds a retained message, a Mosquitto
/// database is reported as not read, nothing imported from it: neither the
/// start-up report nor the journal says the store starts empty, and the
/// retained message is recovered. The Mosquitto database is left as it
/// was.
#[test]
fn a_mosquitto_database_beside_a_store_with_data_is_reported_as_not_read() {
    let dir = temp_dir("beside-data");
    std::fs::write(
        dir.join("m.conf"),
        "listener 0 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location ./\nlog_dest file ./j.log\n",
    )
    .unwrap();
    let (mut first, address) = start(&dir);
    let mut publisher = client(address, "pub");
    // A retained QoS 1 PUBLISH of `kept` on `r`.
    publisher
        .write_all(b"\x33\x09\x00\x01r\x00\x01kept")
        .unwrap();
    let mut puback = [0u8; 4];
    publisher.read_exact(&mut puback).unwrap();
    assert_eq!(puback, [0x40, 0x02, 0x00, 0x01], "PUBACK");
    drop(publisher);
    assert!(stop(&mut first).success(), "the first run's stop");

    let sentinel = b"\x00\xb5\x00mosquitto db fixture";
    std::fs::write(dir.join("mosquitto.db"), sentinel).unwrap();
    let (mut second, address) = start(&dir);
    let mut subscriber = client(address, "sub");
    subscriber
        .write_all(b"\x82\x06\x00\x01\x00\x01r\x01")
        .unwrap();
    let mut suback = [0u8; 5];
    subscriber.read_exact(&mut suback).unwrap();
    assert_eq!(suback, [0x90, 0x03, 0x00, 0x01, 0x01], "SUBACK");
    let mut publish = [0u8; 11];
    subscriber.read_exact(&mut publish).unwrap();
    drop(subscriber);
    let status = stop(&mut second);
    let mut stderr = String::new();
    second
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(status.success(), "the second run's stop: {stderr}");
    assert_eq!(publish[0] & 0xf1, 0x31, "a retained PUBLISH: {publish:?}");
    assert!(publish.ends_with(b"kept"), "{publish:?}");

    let found = dir.join("mosquitto.db");
    let warning = stderr
        .lines()
        .find(|line| line.contains("Mosquitto database"))
        .unwrap_or_else(|| panic!("no report of the Mosquitto database: {stderr}"));
    assert!(
        warning.starts_with("mqttiumd: warning: a Mosquitto database was found at ")
            && warning.ends_with("mosquitto.db and is not read: nothing is imported from it"),
        "{stderr}"
    );
    let journal = std::fs::read_to_string(dir.join("j.log")).unwrap();
    let record = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|record| record["kind"] == "mosquitto_db_found")
        .unwrap_or_else(|| panic!("no mosquitto_db_found record: {journal}"));
    assert_eq!(record["details"]["read"], false, "{record}");
    assert_eq!(
        record["details"]["effect"], "nothing is imported from it",
        "{record}"
    );
    assert!(!journal.contains("start empty"), "{journal}");
    assert_eq!(std::fs::read(&found).unwrap(), sentinel);
    let _ = std::fs::remove_dir_all(&dir);
}
