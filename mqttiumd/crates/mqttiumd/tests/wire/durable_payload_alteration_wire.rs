//! A payload byte altered inside the store file while SQLite stays structurally
//! valid (`PRAGMA integrity_check` reports `ok`), contrasted with an altered
//! payload byte inside an uncheckpointed `log`-mode `.mlog` segment.
//!
//! Pure outside-only wire tests: nothing imported from inside the broker
//! crate, stores kept under `/dev/shm` and removed on drop.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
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
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("broker stdout"))
            .read_line(&mut line)
            .expect("read broker readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.trim_end_matches(',').parse().ok())
            .unwrap_or_else(|| panic!("unexpected readiness line of {label}: {line:?}"));
        Broker {
            child: Some(child),
            addr,
            events,
        }
    }
}

impl Drop for Case {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
    events: PathBuf,
}

impl Broker {
    fn stop(mut self) -> PathBuf {
        let mut child = self.child.take().expect("running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM).expect("send SIGTERM");
        let status = child.wait().expect("wait for broker");
        assert!(status.success(), "clean stop failed: {status}");
        self.events.clone()
    }

    fn kill(mut self) {
        let mut child = self.child.take().expect("running broker");
        child.kill().expect("send SIGKILL");
        let status = child.wait().expect("wait for killed broker");
        assert_eq!(status.signal(), Some(9));
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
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

struct Client {
    stream: TcpStream,
    session_present: bool,
}

impl Client {
    fn connect(addr: SocketAddr, client_id: &str, clean_start: bool, expiry: u32) -> Self {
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
            session_present: false,
        };
        client.send(&encode_packet(0x10, &body));
        let (first, connack) = client.read_packet();
        assert!(first == 0x20 && connack[1] == 0x00);
        client.session_present = (connack[0] & 0x01) != 0;
        client
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).expect("write packet");
    }

    fn read_packet(&mut self) -> (u8, Vec<u8>) {
        let mut b = [0u8; 1];
        self.stream.read_exact(&mut b).expect("read fixed byte");
        let first = b[0];
        let (mut len, mut shift) = (0usize, 0u32);
        loop {
            self.stream.read_exact(&mut b).expect("read rem len");
            len |= usize::from(b[0] & 0x7f) << shift;
            shift += 7;
            if b[0] & 0x80 == 0 {
                break;
            }
        }
        let mut body = vec![0u8; len];
        self.stream.read_exact(&mut body).expect("read body");
        (first, body)
    }

    fn subscribe(&mut self, filter: &str, qos: u8) {
        let mut body = vec![0, 1, 0];
        push_utf8(&mut body, filter);
        body.push(qos);
        self.send(&encode_packet(0x82, &body));
        let (first, suback) = self.read_packet();
        assert_eq!((first, suback.as_slice()), (0x90, &[0, 1, 0, qos][..]));
    }

    fn publish_qos1(&mut self, packet_id: u16, topic: &str, payload: &[u8], retain: bool) {
        let mut body = Vec::new();
        push_utf8(&mut body, topic);
        body.extend_from_slice(&packet_id.to_be_bytes());
        body.push(0);
        body.extend_from_slice(payload);
        self.send(&encode_packet(0x32 | u8::from(retain), &body));
        let (first, ack) = self.read_packet();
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

    fn next_publish(&mut self) -> (String, Vec<u8>, u16, bool) {
        let (first, body) = self.read_packet();
        assert_eq!(first & 0xf0, 0x30);
        let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let topic = std::str::from_utf8(&body[2..2 + topic_len])
            .expect("utf8")
            .to_owned();
        let mut at = 2 + topic_len;
        let pid = u16::from_be_bytes([body[at], body[at + 1]]);
        at += 2;
        let prop_len = usize::from(body[at]);
        at += 1 + prop_len;
        (topic, body[at..].to_vec(), pid, (first & 0x01) != 0)
    }

    fn puback(&mut self, packet_id: u16) {
        let [hi, lo] = packet_id.to_be_bytes();
        self.send(&[0x40, 2, hi, lo]);
    }

    fn disconnect(mut self) {
        self.send(&[0xe0, 0]);
        let mut rest = Vec::new();
        self.stream.read_to_end(&mut rest).expect("eof");
    }
}

fn flip_first_byte(orig: &[u8]) -> Vec<u8> {
    let mut flipped = orig.to_vec();
    flipped[0] ^= 0x01;
    flipped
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

fn flip_stored_payloads_in_sqlite_file(db: &Path) {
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
    flip_unique_occurrence(&mut image, ORIG_QUEUED);
    flip_unique_occurrence(&mut image, ORIG_RETAINED);
    std::fs::write(db, &image).expect("write altered store.sqlite");
    {
        let conn = rusqlite::Connection::open(db).expect("reopen store.sqlite");
        let after: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity_check after");
        assert_eq!(after, "ok");
    }
}

/// In both `durable` and a checkpointed `log` image (`store.sqlite`), flipping
/// a payload byte inside the raw SQLite file leaves `PRAGMA integrity_check`
/// valid; the broker starts without error and delivers the altered bytes on
/// both queued and retained paths.
#[test]
fn payload_byte_flipped_inside_valid_sqlite_is_delivered_without_detection() {
    for mode in ["durable", "log"] {
        let case = Case::new("sqlite-flip", mode);
        let broker1 = case.start("run1");
        let mut sub = Client::connect(broker1.addr, CLIENT_ID, false, 600);
        assert!(!sub.session_present);
        sub.subscribe(QUEUED_TOPIC, 1);
        sub.disconnect();

        let mut pub_client = Client::connect(broker1.addr, "alter-pub", true, 0);
        pub_client.publish_qos1(1, QUEUED_TOPIC, ORIG_QUEUED, false);
        pub_client.publish_qos1(2, RETAINED_TOPIC, ORIG_RETAINED, true);
        pub_client.disconnect();
        broker1.stop();

        flip_stored_payloads_in_sqlite_file(&case.db_path());

        let broker2 = case.start("run2");
        let mut sub = Client::connect(broker2.addr, CLIENT_ID, false, 600);
        assert!(sub.session_present);
        let (q_topic, q_bytes, q_pid, q_retain) = sub.next_publish();
        assert_eq!(
            (q_topic.as_str(), q_bytes.as_slice(), q_retain),
            (QUEUED_TOPIC, flip_first_byte(ORIG_QUEUED).as_slice(), false),
            "{mode}: expected altered queued bytes"
        );
        sub.puback(q_pid);
        sub.disconnect();

        let mut obs = Client::connect(broker2.addr, "alter-obs", true, 0);
        obs.subscribe(RETAINED_TOPIC, 1);
        let (r_topic, r_bytes, r_pid, r_retain) = obs.next_publish();
        assert_eq!(
            (r_topic.as_str(), r_bytes.as_slice(), r_retain),
            (
                RETAINED_TOPIC,
                flip_first_byte(ORIG_RETAINED).as_slice(),
                true
            ),
            "{mode}: expected altered retained bytes"
        );
        obs.puback(r_pid);
        obs.disconnect();

        let events2 = broker2.stop();
        let journal = std::fs::read_to_string(&events2).expect("read run2 events");
        assert!(
            !journal.contains("durable_read"),
            "{mode}: unexpected durable_read error in journal: {journal}"
        );
    }
}

/// In `log` mode before a checkpoint, frames in `store.sqlite.mlog` carry a
/// CRC-32C checksum: flipping a payload byte in a non-tail frame is detected
/// on reopen and refuses startup with `durable_read` / `InvalidData`.
#[test]
fn payload_byte_flipped_inside_log_segment_is_refused_on_open() {
    let case = Case::new("mlog-flip", "log");
    let broker1 = case.start("run1");
    let mut sub = Client::connect(broker1.addr, CLIENT_ID, false, 600);
    assert!(!sub.session_present);
    sub.subscribe(QUEUED_TOPIC, 1);
    sub.disconnect();

    let mut pub_client = Client::connect(broker1.addr, "alter-pub", true, 0);
    pub_client.publish_qos1(1, QUEUED_TOPIC, ORIG_QUEUED, false);
    // Commit a subsequent record so the corrupted frame is not a torn tail.
    pub_client.publish_qos1(2, TAIL_TOPIC, TAIL_PAYLOAD, true);
    broker1.kill();

    let mut mlog = std::fs::read(case.mlog_path()).expect("read store.sqlite.mlog");
    flip_unique_occurrence(&mut mlog, ORIG_QUEUED);
    std::fs::write(case.mlog_path(), &mlog).expect("write altered mlog");

    let (mut cmd, events2) = case.command("run2");
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mqttiumd on corrupted mlog");
    let mut line = String::new();
    let _ = BufReader::new(child.stdout.take().expect("stdout")).read_line(&mut line);
    if line.starts_with("mqttiumd ready ") {
        let _ = child.kill();
        let _ = child.wait();
        panic!("broker accepted corrupted non-tail .mlog frame instead of refusing: {line:?}");
    }
    let status = child.wait().expect("wait for refused broker");
    assert!(
        !status.success(),
        "broker must refuse a corrupted non-tail frame in .mlog (exit {status})"
    );
    let journal = std::fs::read_to_string(&events2).expect("read run2 events");
    assert!(
        journal.contains("\"durable_read\"") && journal.contains("\"InvalidData\""),
        "expected durable_read/InvalidData refusal, got journal:\n{journal}"
    );
}
