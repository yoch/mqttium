//! A payload byte altered in the files of a store, where SQLite finds nothing
//! (`PRAGMA integrity_check` reports `ok`), or in the log: no client gets it.
//!
//! Pure outside-only wire tests: nothing imported from inside the broker
//! crate, stores kept under `/dev/shm` and removed on drop.
#![cfg(target_os = "linux")]

use crate::support::{Broker, Client, read_packet};
use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);
const CLIENT_ID: &str = "alter-subscriber";
const QUEUED_TOPIC: &str = "alter/queued";
const RETAINED_TOPIC: &str = "alter/retained";
const TAIL_TOPIC: &str = "alter/tail";
const ORIG_QUEUED: &[u8] = b"original-queued-bytes-0123456789";
const ORIG_RETAINED: &[u8] = b"original-retained-bytes-9876543210";
const TAIL_PAYLOAD: &[u8] = b"subsequent-committed-tail-record";

struct Case {
    dir: PathBuf,
    mode: &'static str,
}

impl Case {
    fn new(name: &str, mode: &'static str) -> Self {
        static SERIAL: AtomicU32 = AtomicU32::new(0);
        let root = if Path::new("/dev/shm").is_dir() {
            PathBuf::from("/dev/shm")
        } else {
            std::env::temp_dir()
        };
        let dir = root.join(format!(
            "mqttiumd-payload-alter-{name}-{mode}-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create case dir");
        Self { dir, mode }
    }

    fn db_path(&self) -> PathBuf {
        self.dir.join("store.sqlite")
    }

    fn mlog_path(&self) -> PathBuf {
        self.dir.join("store.sqlite.mlog")
    }

    fn command(&self, label: &str) -> (Command, PathBuf) {
        let events = self.dir.join(format!("{label}.events.jsonl"));
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        cmd.arg("--db")
            .arg(self.db_path())
            .args(["--storage-mode", self.mode, "--listen", "127.0.0.1:0"])
            .arg("--events")
            .arg(&events);
        (cmd, events)
    }

    fn start(&self, label: &str) -> Broker {
        let (mut cmd, events) = self.command(label);
        Broker::start_list(&mut cmd).with_events(events)
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn push_utf8(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u16).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

fn encode_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(first);
    let mut rem = body.len();
    loop {
        let mut byte = (rem % 128) as u8;
        rem /= 128;
        if rem > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if rem == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn subscribe_packet(filter: &str, qos: u8) -> Vec<u8> {
    let mut body = vec![0, 1, 0];
    push_utf8(&mut body, filter);
    body.push(qos);
    encode_packet(0x82, &body)
}

impl Client {
    /// Sends CONNECT, and reads nothing.
    fn connecting(addr: SocketAddr, client_id: &str, clean_start: bool, expiry: u32) -> Self {
        let stream = TcpStream::connect(addr).expect("tcp connect");
        stream.set_read_timeout(Some(WAIT)).expect("read timeout");
        stream.set_write_timeout(Some(WAIT)).expect("write timeout");
        let mut body = Vec::new();
        push_utf8(&mut body, "MQTT");
        body.extend_from_slice(&[5, if clean_start { 0x02 } else { 0x00 }, 0, 60, 5, 0x11]);
        body.extend_from_slice(&expiry.to_be_bytes());
        push_utf8(&mut body, client_id);
        let mut client = Self {
            stream,
            level: 5,
            session_present: false,
        };
        client.send(&encode_packet(0x10, &body));
        client
    }

    fn connect_payload(addr: SocketAddr, client_id: &str, clean_start: bool, expiry: u32) -> Self {
        let mut client = Self::connecting(addr, client_id, clean_start, expiry);
        let (first, connack) = client.read();
        assert!(first == 0x20 && connack[1] == 0x00);
        client.session_present = (connack[0] & 0x01) != 0;
        client
    }

    fn subscribe_payload(&mut self, filter: &str, qos: u8) {
        self.send(&subscribe_packet(filter, qos));
        let (first, suback) = self.read();
        assert_eq!((first, suback.as_slice()), (0x90, &[0, 1, 0, qos][..]));
    }

    fn publish_qos1_payload(&mut self, packet_id: u16, topic: &str, payload: &[u8], retain: bool) {
        let mut body = Vec::new();
        push_utf8(&mut body, topic);
        body.extend_from_slice(&packet_id.to_be_bytes());
        body.push(0);
        body.extend_from_slice(payload);
        self.send(&encode_packet(0x32 | u8::from(retain), &body));
        let (first, ack) = self.read();
        assert_eq!(first, 0x40);
        assert_eq!(&ack[..2], &packet_id.to_be_bytes());
        if ack.len() > 2 {
            assert!(
                matches!(ack[2], 0x00 | 0x10),
                "PUBACK refused: {:#04x}",
                ack[2]
            );
        }
    }

    fn disconnect_payload(mut self) {
        self.send(&[0xe0, 0]);
        let mut rest = Vec::new();
        self.stream.read_to_end(&mut rest).expect("eof");
    }
}

fn flip_unique_occurrence(image: &mut [u8], needle: &[u8]) {
    let mut matches = image
        .windows(needle.len())
        .enumerate()
        .filter_map(|(idx, window)| (window == needle).then_some(idx));
    let at = matches.next().expect("payload bytes not found in file");
    assert!(matches.next().is_none(), "expected unique occurrence");
    image[at] ^= 0x01;
}

fn flip_stored_payload_in_sqlite_file(db: &Path, payload: &[u8]) {
    {
        let conn = rusqlite::Connection::open(db).expect("open store.sqlite");
        let before: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity_check before");
        assert_eq!(before, "ok");
    }
    let wal = PathBuf::from(format!("{}-wal", db.display()));
    assert!(
        !wal.exists() || std::fs::metadata(&wal).map(|m| m.len()).unwrap_or(0) == 0,
        "expected clean stop to checkpoint WAL"
    );
    let mut image = std::fs::read(db).expect("read raw store.sqlite");
    flip_unique_occurrence(&mut image, payload);
    std::fs::write(db, &image).expect("write altered store.sqlite");
    {
        let conn = rusqlite::Connection::open(db).expect("reopen store.sqlite");
        let after: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity_check after");
        assert_eq!(after, "ok");
    }
}

/// The start of `command` is refused for a file that is damaged.
fn assert_start_is_refused((mut command, events): (Command, PathBuf)) {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd");
    let mut line = String::new();
    let _ = BufReader::new(child.stdout.take().expect("stdout")).read_line(&mut line);
    if line.starts_with("mqttiumd ready ") {
        let _ = child.kill();
        let _ = child.wait();
        panic!("a damaged store is served: {line:?}");
    }
    assert_stopped_for_damage(child.wait().expect("wait"), &events);
}

fn assert_stopped_for_damage(status: ExitStatus, events: &Path) {
    assert!(!status.success(), "{status}");
    let journal = std::fs::read_to_string(events).expect("read events");
    assert!(
        journal.contains("\"durable_read\"") && journal.contains("\"InvalidData\""),
        "{journal}"
    );
}

/// One byte of a stored content is altered in `store.sqlite`, which SQLite
/// finds whole. In `log` mode the start reads every content, and is refused.
/// In `durable` mode it reads none: the broker stops at the first read of this
/// one, for a session that comes back or for a new subscription, before it
/// sends anything of it.
#[test]
fn a_payload_byte_altered_in_the_file_reaches_no_client() {
    for mode in ["durable", "log"] {
        for altered in [ORIG_QUEUED, ORIG_RETAINED] {
            let case = Case::new("sqlite-flip", mode);
            let broker = case.start("run1");
            let mut sub = Client::connect_payload(broker.addr, CLIENT_ID, false, 600);
            assert!(!sub.session_present);
            sub.subscribe_payload(QUEUED_TOPIC, 1);
            sub.disconnect_payload();
            let mut publisher = Client::connect_payload(broker.addr, "alter-pub", true, 0);
            publisher.publish_qos1_payload(1, QUEUED_TOPIC, ORIG_QUEUED, false);
            publisher.publish_qos1_payload(2, RETAINED_TOPIC, ORIG_RETAINED, true);
            publisher.disconnect_payload();
            broker.stop();
            flip_stored_payload_in_sqlite_file(&case.db_path(), altered);

            if mode == "log" {
                assert_start_is_refused(case.command("run2"));
                continue;
            }
            let mut broker = case.start("run2");
            let mut reader = if altered == ORIG_QUEUED {
                Client::connecting(broker.addr, CLIENT_ID, false, 600)
            } else {
                let mut reader = Client::connect_payload(broker.addr, "alter-obs", true, 0);
                reader.send(&subscribe_packet(RETAINED_TOPIC, 1));
                reader
            };
            while let Ok((first, body)) = read_packet(&mut reader.stream) {
                assert_ne!(first & 0xf0, 0x30, "delivered: {body:?}");
            }
            let status = broker.child.wait().expect("wait");
            assert_stopped_for_damage(status, &broker.events);
        }
    }
}

/// In `log` mode before a checkpoint, frames in `store.sqlite.mlog` carry a
/// CRC-32C checksum: flipping a payload byte in a non-tail frame is detected
/// on reopen and refuses startup with `durable_read` / `InvalidData`.
#[test]
fn payload_byte_flipped_inside_log_segment_is_refused_on_open() {
    let case = Case::new("mlog-flip", "log");
    let broker1 = case.start("run1");
    let mut sub = Client::connect_payload(broker1.addr, CLIENT_ID, false, 600);
    assert!(!sub.session_present);
    sub.subscribe_payload(QUEUED_TOPIC, 1);
    sub.disconnect_payload();

    let mut pub_client = Client::connect_payload(broker1.addr, "alter-pub", true, 0);
    pub_client.publish_qos1_payload(1, QUEUED_TOPIC, ORIG_QUEUED, false);
    // Commit a subsequent record so the corrupted frame is not a torn tail.
    pub_client.publish_qos1_payload(2, TAIL_TOPIC, TAIL_PAYLOAD, true);
    broker1.kill();

    let mut mlog = std::fs::read(case.mlog_path()).expect("read store.sqlite.mlog");
    flip_unique_occurrence(&mut mlog, ORIG_QUEUED);
    std::fs::write(case.mlog_path(), &mlog).expect("write altered mlog");

    assert_start_is_refused(case.command("run2"));
}
