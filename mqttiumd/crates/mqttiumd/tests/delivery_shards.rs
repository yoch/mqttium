//! End-to-end TCP wire and crash-recovery integration tests of the
//! multi-core resident `DeliveryShard` workers (`--delivery-shards K`,
//! record 0066).
#![cfg(target_os = "linux")]
#[path = "support/journal.rs"]
mod journal;
#[path = "support/recorded.rs"]
mod recorded;

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
    address: SocketAddr,
    directory: PathBuf,
    keep_dir: bool,
}

impl Broker {
    fn start(name: &str, mode: &str, shards: usize) -> Self {
        static SERIAL: AtomicU32 = AtomicU32::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-shards-{name}-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        Self::spawn_in(directory, mode, shards, false, false, 0)
    }

    fn spawn_in(
        directory: PathBuf,
        mode: &str,
        shards: usize,
        existing_db: bool,
        keep_dir: bool,
        generation: usize,
    ) -> Self {
        Self::spawn_with_args(
            directory,
            mode,
            shards,
            existing_db,
            keep_dir,
            generation,
            &[],
        )
    }

    fn spawn_with_args(
        directory: PathBuf,
        mode: &str,
        shards: usize,
        existing_db: bool,
        keep_dir: bool,
        generation: usize,
        extra_args: &[&str],
    ) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        let db_flag = if existing_db { "--existing-db" } else { "--db" };
        cmd.arg(db_flag)
            .arg(directory.join("store.sqlite"))
            .args(["--listen", "127.0.0.1:0"])
            .arg("--events")
            .arg(directory.join(format!("events-{generation}.jsonl")))
            .args(["--storage-mode", mode])
            .args(["--delivery-shards", &shards.to_string()])
            .args(["--max-connections", "128"])
            .args(extra_args)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = cmd.spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line
            .strip_prefix("mqttiumd ready ")
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|text| text.parse().ok())
            .unwrap_or_else(|| panic!("unexpected readiness line: {line:?}"));
        Self {
            child,
            address,
            directory,
            keep_dir,
        }
    }

    /// `start` with `extra_args` on the command line.
    fn start_with_args(name: &str, mode: &str, shards: usize, extra_args: &[&str]) -> Self {
        static SERIAL: AtomicU32 = AtomicU32::new(0);
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-shards-{name}-{}-a{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        Self::spawn_with_args(directory, mode, shards, false, false, 0, extra_args)
    }

    /// The committed store results of `command_kind` the journal of
    /// `generation` holds (an audit journal).
    fn committed(&self, generation: usize, command_kind: &str) -> usize {
        let path = self.directory.join(format!("events-{generation}.jsonl"));
        std::fs::read_to_string(&path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| {
                event["kind"] == "store_result"
                    && event["command_kind"] == command_kind
                    && event["details"]["outcome"] == "Committed"
            })
            .count()
    }

    /// Waits until the journal of `generation` holds `count` committed
    /// store results of `command_kind`: the commits a following step must
    /// not precede. 30 s is a watchdog only.
    fn await_committed(&self, generation: usize, command_kind: &str, count: usize) {
        let path = self.directory.join(format!("events-{generation}.jsonl"));
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let committed = self.committed(generation, command_kind);
            if committed >= count {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{committed} of {count} {command_kind} commits in {}",
                path.display()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn kill_hard(mut self) -> PathBuf {
        self.keep_dir = true;
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.directory.clone()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if std::thread::panicking() {
            if let Ok(status) = self.child.try_wait() {
                eprintln!("=== broker status on panic: {status:?} ===");
            }
            if let Ok(entries) = std::fs::read_dir(&self.directory) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                        && let Ok(text) = std::fs::read_to_string(&path)
                    {
                        let lines: Vec<_> = text.lines().collect();
                        let start = lines.len().saturating_sub(25);
                        eprintln!("=== tail {} ===", path.display());
                        for l in &lines[start..] {
                            eprintln!("{l}");
                        }
                    }
                }
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        if !self.keep_dir {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }
}

#[test]
fn startup_reports_the_effective_collection_identifier_and_expiry_bounds() {
    let broker = Broker::start("limits", "volatile", 2);
    let text = recorded::recorded("the bounds", || {
        let text = journal::journal_file_text(broker.directory.join("events-0.jsonl"));
        ["ready", "message_expiry_clock", "receipt_policy"]
            .iter()
            .all(|kind| text.contains(&format!("\"kind\":\"{kind}\"")))
            .then_some(text)
    });
    let events: Vec<serde_json::Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let details =
        |kind: &str| &events.iter().find(|event| event["kind"] == kind).unwrap()["details"];
    let ready = details("ready");
    assert_eq!(ready["outgoing_packet_identifier_probe_limit"], 65_535);
    assert_eq!(ready["outgoing_packet_identifier_bitmap_bits"], 512);
    assert_eq!(ready["outgoing_packet_identifier_fallback_probes"], 65_023);
    assert_eq!(ready["outgoing_per_connection"], 256);
    assert_eq!(ready["qos0_window"], 224);
    assert_eq!(ready["qos0_output_reserve"], 32);
    assert_eq!(ready["output_slots"], 256);
    assert_eq!(ready["session_expiry_timer_slots"], 4096);
    // Mirrors the private `SESSION_EXPIRY_PER_TURN` of
    // `crates/mqttiumd/src/runtime.rs`, out of reach of this test crate:
    // change both together.
    assert_eq!(ready["session_expiry_per_turn"], 32);
    assert_eq!(details("message_expiry_clock")["batch"], 4);
    let policy = details("receipt_policy");
    assert_eq!(policy["receipt_collection_rows"], 512);
    assert_eq!(policy["receipt_collection_bytes"], 24 * 1024 * 1024);
    assert_eq!(policy["receipt_collection_field_bytes"], 2 * 1024 * 1024);
}

fn push_str(value: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn encode_packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 5);
    out.push(first);
    let mut len = body.len();
    loop {
        let mut b = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            b |= 0x80;
        }
        out.push(b);
        if len == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn read_packet(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let mut len = 0usize;
    let mut shift = 0;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b)?;
        len |= usize::from(b[0] & 0x7f) << shift;
        if b[0] & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok((first[0], body))
}

fn connect_v5_opts(
    addr: SocketAddr,
    client_id: &str,
    clean_start: bool,
    session_expiry: u32,
    receive_maximum: Option<u16>,
    max_packet_size: Option<u32>,
) -> (TcpStream, bool) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut body = Vec::new();
    push_str("MQTT", &mut body);
    body.push(5);
    body.push(if clean_start { 0x02 } else { 0x00 });
    body.extend_from_slice(&60u16.to_be_bytes());
    let mut props = Vec::new();
    if session_expiry != 0 {
        props.push(0x11);
        props.extend_from_slice(&session_expiry.to_be_bytes());
    }
    if let Some(rm) = receive_maximum {
        props.push(0x21);
        props.extend_from_slice(&rm.to_be_bytes());
    }
    if let Some(mps) = max_packet_size {
        props.push(0x27);
        props.extend_from_slice(&mps.to_be_bytes());
    }
    body.push(u8::try_from(props.len()).unwrap());
    body.extend_from_slice(&props);
    push_str(client_id, &mut body);
    stream.write_all(&encode_packet(0x10, &body)).unwrap();
    let (hdr, resp) = read_packet(&mut stream).unwrap();
    assert_eq!(hdr, 0x20, "expected CONNACK for {client_id}");
    assert_eq!(resp[1], 0x00, "CONNACK refused for {client_id}: {resp:?}");
    let session_present = (resp[0] & 0x01) != 0;
    (stream, session_present)
}

fn connect_v5(addr: SocketAddr, client_id: &str) -> TcpStream {
    connect_v5_opts(addr, client_id, true, 0, None, None).0
}

fn subscribe_v5(stream: &mut TcpStream, pid: u16, filter: &str, qos: u8) {
    let mut body = Vec::new();
    body.extend_from_slice(&pid.to_be_bytes());
    body.push(0);
    push_str(filter, &mut body);
    body.push(qos);
    stream.write_all(&encode_packet(0x82, &body)).unwrap();
    let (hdr, resp) = read_packet(stream).unwrap();
    assert_eq!(hdr, 0x90, "expected SUBACK");
    assert_eq!(u16::from_be_bytes([resp[0], resp[1]]), pid);
    assert!(
        resp.last().copied().unwrap_or(0x80) <= qos,
        "SUBACK refused: {resp:?}"
    );
}

fn publish_packet(qos: u8, retain: bool, pid: Option<u16>, topic: &str, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(topic.len() + payload.len() + 8);
    push_str(topic, &mut body);
    if let Some(pid) = pid {
        body.extend_from_slice(&pid.to_be_bytes());
    }
    body.push(0);
    body.extend_from_slice(payload);
    let flags = (qos << 1) | u8::from(retain);
    encode_packet(0x30 | flags, &body)
}

fn decode_v5_publish(hdr: u8, body: &[u8]) -> (u8, bool, String, Option<u16>, Vec<u8>) {
    let qos = (hdr >> 1) & 0x03;
    let retain = (hdr & 0x01) != 0;
    let tlen = usize::from(u16::from_be_bytes([body[0], body[1]]));
    let topic = std::str::from_utf8(&body[2..2 + tlen]).unwrap().to_owned();
    let mut pos = 2 + tlen;
    let pid = if qos > 0 {
        let p = u16::from_be_bytes([body[pos], body[pos + 1]]);
        pos += 2;
        Some(p)
    } else {
        None
    };
    // Decode property length varint
    let mut prop_len = 0usize;
    let mut shift = 0;
    loop {
        let b = body[pos];
        pos += 1;
        prop_len |= usize::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    pos += prop_len;
    (qos, retain, topic, pid, body[pos..].to_vec())
}

fn send_ack(stream: &mut TcpStream, first: u8, pid: u16) {
    stream
        .write_all(&encode_packet(first, &pid.to_be_bytes()))
        .unwrap();
}

fn run_fanout_1x16(mode: &'static str, total: usize) {
    let broker = Broker::start(&format!("fanout-{mode}"), mode, 2);
    let addr = broker.address;
    let n_subs = 16usize;

    let mut sub_handles = Vec::with_capacity(n_subs);
    let ready = Arc::new(AtomicUsize::new(0));
    for i in 0..n_subs {
        let ready = Arc::clone(&ready);
        sub_handles.push(thread::spawn(move || {
            let mut sub = connect_v5(addr, &format!("fan-sub-{i}"));
            subscribe_v5(&mut sub, 1, "fanout/topic", 1);
            ready.fetch_add(1, Ordering::Release);
            let mut expected = 0usize;
            while expected < total {
                let (hdr, body) = read_packet(&mut sub).unwrap();
                assert_eq!(hdr & 0xf0, 0x30, "sub {i} unexpected packet {hdr:#x}");
                let (qos, _retain, topic, pid, payload) = decode_v5_publish(hdr, &body);
                assert_eq!(qos, 1);
                assert_eq!(topic, "fanout/topic");
                let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
                assert_eq!(
                    got, expected,
                    "sub {i} out of FIFO order in {mode}: expected {expected}, got {got}"
                );
                send_ack(&mut sub, 0x40, pid.unwrap());
                expected += 1;
            }
            let _ = sub.write_all(&[0xe0, 0x00]);
        }));
    }

    let wait = Instant::now();
    while ready.load(Ordering::Acquire) < n_subs {
        assert!(wait.elapsed() < Duration::from_secs(10));
        thread::sleep(Duration::from_millis(2));
    }

    let mut pub_stream = connect_v5(addr, "fan-pub");
    let window = 8usize;
    let mut sent = 0usize;
    let mut acked = 0usize;
    while acked < total {
        while sent < total && sent - acked < window {
            let pid = ((sent % 60_000) + 1) as u16;
            let mut payload = [0u8; 64];
            payload[..8].copy_from_slice(&sent.to_be_bytes());
            pub_stream
                .write_all(&publish_packet(
                    1,
                    false,
                    Some(pid),
                    "fanout/topic",
                    &payload,
                ))
                .unwrap();
            sent += 1;
        }
        let (hdr, body) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(hdr, 0x40, "expected PUBACK");
        let reason = if body.len() >= 3 { body[2] } else { 0x00 };
        assert!(reason < 0x80, "refused PUBACK reason {reason:#x} in {mode}");
        acked += 1;
    }

    for h in sub_handles {
        h.join().unwrap();
    }
}

#[test]
fn sharded_fanout_1x16_qos1_fifo_exact_delivery_across_storage_modes() {
    run_fanout_1x16("volatile", 400);
    run_fanout_1x16("log", 400);
    run_fanout_1x16("durable", 60);
}

#[test]
fn sharded_slow_subscriber_isolation_and_fifo_drain() {
    let broker = Broker::start("slow-iso", "log", 2);
    let addr = broker.address;
    let total = 80usize;
    // The slow subscriber drains in at least 80 * 40 ms = 3.2 s, and a
    // publisher it paced would take at least 78 * 40 ms = 3.1 s. The fast
    // subscribers must be done within 2 s, room for a loaded runner: 1.41 s
    // at worst on CI before the slow subscriber went from 8 to 40 ms (report
    // 0048). A per-subscriber buffer of fewer than 28 publications that
    // paced the publisher would still exceed it.
    let slow_ack_delay = Duration::from_millis(40);
    let fast_bound = Duration::from_secs(2);

    let ready = Arc::new(AtomicUsize::new(0));
    let fast_done = Arc::new(AtomicUsize::new(0));
    let slow_done = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    // 1 slow subscriber with RM=2
    {
        let ready = Arc::clone(&ready);
        let slow_done = Arc::clone(&slow_done);
        handles.push(thread::spawn(move || {
            let (mut sub, _) = connect_v5_opts(addr, "slow-sub", true, 0, Some(2), None);
            subscribe_v5(&mut sub, 1, "iso/topic", 1);
            ready.fetch_add(1, Ordering::Release);
            let mut expected = 0usize;
            while expected < total {
                let (hdr, body) = read_packet(&mut sub).unwrap();
                assert_eq!(hdr & 0xf0, 0x30);
                let (_qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
                let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
                assert_eq!(got, expected, "slow-sub FIFO violation");
                thread::sleep(slow_ack_delay);
                send_ack(&mut sub, 0x40, pid.unwrap());
                expected += 1;
            }
            slow_done.fetch_add(1, Ordering::Release);
        }));
    }

    // 3 fast subscribers across shards
    for i in 0..3usize {
        let ready = Arc::clone(&ready);
        let fast_done = Arc::clone(&fast_done);
        handles.push(thread::spawn(move || {
            let mut sub = connect_v5(addr, &format!("fast-sub-{i}"));
            subscribe_v5(&mut sub, 1, "iso/topic", 1);
            ready.fetch_add(1, Ordering::Release);
            let mut expected = 0usize;
            while expected < total {
                let (hdr, body) = read_packet(&mut sub).unwrap();
                assert_eq!(hdr & 0xf0, 0x30);
                let (_qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
                let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
                assert_eq!(got, expected, "fast-sub-{i} FIFO violation");
                send_ack(&mut sub, 0x40, pid.unwrap());
                expected += 1;
            }
            fast_done.fetch_add(1, Ordering::Release);
        }));
    }

    while ready.load(Ordering::Acquire) < 4 {
        thread::sleep(Duration::from_millis(2));
    }

    let start = Instant::now();
    let mut pub_stream = connect_v5(addr, "iso-pub");
    for seq in 0..total {
        let pid = (seq + 1) as u16;
        let mut payload = [0u8; 32];
        payload[..8].copy_from_slice(&seq.to_be_bytes());
        pub_stream
            .write_all(&publish_packet(1, false, Some(pid), "iso/topic", &payload))
            .unwrap();
        let (hdr, body) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(hdr, 0x40);
        let reason = if body.len() >= 3 { body[2] } else { 0x00 };
        assert!(reason < 0x80);
    }

    let wait = Instant::now();
    while fast_done.load(Ordering::Acquire) < 3 && wait.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(fast_done.load(Ordering::Acquire), 3);
    assert!(
        start.elapsed() < fast_bound,
        "fast subscribers appeared blocked by slow subscriber: {:?}",
        start.elapsed()
    );

    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(slow_done.load(Ordering::Acquire), 1);
}

#[test]
fn sharded_bidirectional_fanin_qos2_and_max_packet_discard() {
    let broker = Broker::start("bidi-q2", "log", 2);
    let addr = broker.address;

    // Part A: 8 bidirectional clients on the SAME TCP socket (publish QoS 1 + receive QoS 1 + PUBACK)
    let per_client = 30usize;
    let n_clients = 8usize;
    let ready = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for i in 0..n_clients {
        let ready = Arc::clone(&ready);
        handles.push(thread::spawn(move || {
            let mut stream = connect_v5(addr, &format!("bidi-{i}"));
            let my_sub = format!("bidi/ring/{i}");
            let my_pub = format!("bidi/ring/{}", (i + 1) % n_clients);
            subscribe_v5(&mut stream, 1, &my_sub, 1);
            ready.fetch_add(1, Ordering::Release);
            while ready.load(Ordering::Acquire) < n_clients {
                thread::sleep(Duration::from_millis(2));
            }
            let mut sent = 0usize;
            let mut pubacks = 0usize;
            let mut received = 0usize;
            while pubacks < per_client || received < per_client {
                while sent < per_client && sent - pubacks < 4 {
                    let pid = (sent + 10) as u16;
                    stream
                        .write_all(&publish_packet(
                            1,
                            false,
                            Some(pid),
                            &my_pub,
                            &sent.to_be_bytes(),
                        ))
                        .unwrap();
                    sent += 1;
                }
                let (hdr, body) = read_packet(&mut stream).unwrap();
                match hdr & 0xf0 {
                    0x40 => {
                        let reason = if body.len() >= 3 { body[2] } else { 0x00 };
                        assert!(reason < 0x80, "bidi-{i} refused PUBACK {reason:#x}");
                        pubacks += 1;
                    }
                    0x30 => {
                        let (_qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
                        let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
                        assert_eq!(got, received, "bidi-{i} FIFO mismatch");
                        send_ack(&mut stream, 0x40, pid.unwrap());
                        received += 1;
                    }
                    other => panic!("bidi-{i} unexpected packet {other:#x}"),
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    // Part B: QoS 2 end-to-end (PUBLISH -> PUBREC -> PUBREL -> PUBCOMP) through DeliveryShard
    let mut sub2 = connect_v5(addr, "q2-sub");
    subscribe_v5(&mut sub2, 1, "q2/topic", 2);
    let sub2_handle = thread::spawn(move || {
        let mut expected_pub = 0usize;
        let mut completed = 0usize;
        let mut awaiting_pubrel = BTreeSet::new();
        while completed < 16 {
            let (hdr, body) = read_packet(&mut sub2).unwrap();
            match hdr & 0xf0 {
                0x30 => {
                    let (qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
                    assert_eq!(qos, 2);
                    let pid = pid.unwrap();
                    assert_eq!(
                        usize::from_be_bytes(payload[..8].try_into().unwrap()),
                        expected_pub
                    );
                    expected_pub += 1;
                    assert!(awaiting_pubrel.insert(pid));
                    send_ack(&mut sub2, 0x50, pid); // PUBREC
                }
                0x60 => {
                    assert_eq!(hdr, 0x62, "expected PUBREL");
                    let pid = u16::from_be_bytes([body[0], body[1]]);
                    assert!(awaiting_pubrel.remove(&pid), "unexpected PUBREL pid {pid}");
                    send_ack(&mut sub2, 0x70, pid); // PUBCOMP
                    completed += 1;
                }
                other => panic!("unexpected packet in q2-sub: {other:#x}"),
            }
        }
        assert_eq!(expected_pub, 16);
        assert!(awaiting_pubrel.is_empty());
    });
    let mut pub2 = connect_v5(addr, "q2-pub");
    for seq in 0..16usize {
        let pid = (seq + 1) as u16;
        pub2.write_all(&publish_packet(
            2,
            false,
            Some(pid),
            "q2/topic",
            &seq.to_be_bytes(),
        ))
        .unwrap();
        let (hdr, body) = read_packet(&mut pub2).unwrap();
        assert_eq!(hdr, 0x50, "expected PUBREC");
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);
        send_ack(&mut pub2, 0x62, pid); // PUBREL
        let (hdr2, body2) = read_packet(&mut pub2).unwrap();
        assert_eq!(hdr2, 0x70, "expected PUBCOMP");
        assert_eq!(u16::from_be_bytes([body2[0], body2[1]]), pid);
    }
    sub2_handle.join().unwrap();

    // Part C: Maximum Packet Size discard (oversized skipped, small delivered)
    let (mut small_sub, _) = connect_v5_opts(addr, "small-sub", true, 0, None, Some(40));
    subscribe_v5(&mut small_sub, 1, "mps/topic", 1);
    let mut mps_pub = connect_v5(addr, "mps-pub");
    let big_payload = vec![b'B'; 128];
    mps_pub
        .write_all(&publish_packet(
            1,
            false,
            Some(1),
            "mps/topic",
            &big_payload,
        ))
        .unwrap();
    let (h1, _) = read_packet(&mut mps_pub).unwrap();
    assert_eq!(h1, 0x40);
    mps_pub
        .write_all(&publish_packet(1, false, Some(2), "mps/topic", b"ok-small"))
        .unwrap();
    let (h2, _) = read_packet(&mut mps_pub).unwrap();
    assert_eq!(h2, 0x40);

    let (hdr, body) = read_packet(&mut small_sub).unwrap();
    assert_eq!(hdr & 0xf0, 0x30);
    let (_qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
    assert_eq!(payload, b"ok-small");
    send_ack(&mut small_sub, 0x40, pid.unwrap());
}

#[test]
fn full_retained_inventory_rejects_a_new_topic_and_replays_every_admitted_topic() {
    for shards in [0, 2] {
        check_full_retained_inventory(shards);
    }
}

fn check_full_retained_inventory(shards: usize) {
    const TOPICS: u16 = 4_096;
    let broker = Broker::start("retained-inventory", "volatile", shards);
    let mut publisher = connect_v5(broker.address, "inventory-writer");
    for batch in (1..=TOPICS).step_by(8) {
        let mut packets = Vec::new();
        for id in batch..batch + 8 {
            let topic = format!("inventory/{id}");
            packets.extend(publish_packet(1, true, Some(id), &topic, &id.to_be_bytes()));
        }
        publisher.write_all(&packets).unwrap();
        for id in batch..batch + 8 {
            let (header, body) = read_packet(&mut publisher).unwrap();
            assert_eq!(header, 0x40);
            assert_eq!(&body[..2], &id.to_be_bytes());
            assert_eq!(body[2], 0x10, "retained admission {id}");
        }
    }
    let overflow = TOPICS + 1;
    publisher
        .write_all(&publish_packet(
            1,
            true,
            Some(overflow),
            "inventory/overflow",
            b"overflow",
        ))
        .unwrap();
    let (header, body) = read_packet(&mut publisher).unwrap();
    assert_eq!(header, 0x40);
    assert_eq!(&body[..2], &overflow.to_be_bytes());
    assert_eq!(
        body[2], 0x97,
        "a new retained topic must be refused at capacity"
    );

    let mut reader = connect_v5(broker.address, "inventory-reader");
    subscribe_v5(&mut reader, 1, "inventory/+", 1);
    let mut seen = BTreeSet::new();
    for _ in 0..TOPICS {
        let (header, body) = read_packet(&mut reader).unwrap();
        let (qos, retain, topic, pid, payload) = decode_v5_publish(header, &body);
        assert_eq!(qos, 1);
        assert!(retain);
        let id = u16::from_be_bytes(payload.try_into().expect("two-byte inventory payload"));
        assert!((1..=TOPICS).contains(&id));
        assert_eq!(topic, format!("inventory/{id}"));
        assert!(seen.insert(id), "duplicate retained topic {id}");
        send_ack(&mut reader, 0x40, pid.unwrap());
    }

    publisher
        .write_all(&publish_packet(
            1,
            false,
            Some(overflow + 1),
            "inventory/done",
            b"done",
        ))
        .unwrap();
    let (header, body) = read_packet(&mut reader).unwrap();
    let (qos, retain, topic, pid, payload) = decode_v5_publish(header, &body);
    assert_eq!(
        (qos, retain, topic.as_str(), payload.as_slice()),
        (1, false, "inventory/done", b"done".as_slice())
    );
    send_ack(&mut reader, 0x40, pid.unwrap());
}

#[test]
fn sharded_qos0_live_burst_and_retained_replay() {
    const BURST: usize = 150;
    for mode in ["volatile", "log"] {
        let broker = Broker::start(&format!("qos0-ret-{mode}"), mode, 2);
        let addr = broker.address;

        // Publish retained QoS 1 and retained QoS 0 before subscribers exist.
        let mut pub_stream = connect_v5(addr, "ret-pub");
        pub_stream
            .write_all(&publish_packet(1, true, Some(1), "ret/q1", b"retained-q1"))
            .unwrap();
        let (h, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);
        pub_stream
            .write_all(&publish_packet(0, true, None, "ret/q0", b"retained-q0"))
            .unwrap();
        // Sentinel ping to ensure QoS 0 retained publish is committed.
        pub_stream.write_all(&[0xc0, 0x00]).unwrap();
        let (ping, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(ping, 0xd0);

        let mut subs = Vec::new();
        for i in 0..4usize {
            let mut sub = connect_v5(addr, &format!("q0-sub-{i}"));
            subscribe_v5(&mut sub, 1, "ret/#", 1);
            let mut got_ret = BTreeSet::new();
            for _ in 0..2 {
                let (hdr, body) = read_packet(&mut sub).unwrap();
                assert_eq!(hdr & 0xf0, 0x30);
                let (qos, retain, topic, pid, payload) = decode_v5_publish(hdr, &body);
                assert!(retain, "expected retain flag on replay in {mode}");
                if let Some(pid) = pid {
                    send_ack(&mut sub, 0x40, pid);
                }
                got_ret.insert((qos, topic, payload));
            }
            assert!(got_ret.contains(&(1, "ret/q1".to_owned(), b"retained-q1".to_vec())));
            assert!(got_ret.contains(&(0, "ret/q0".to_owned(), b"retained-q0".to_vec())));
            subscribe_v5(&mut sub, 2, "live/q0", 1);
            subs.push(sub);
        }

        for seq in 0..BURST {
            pub_stream
                .write_all(&publish_packet(
                    0,
                    false,
                    None,
                    "live/q0",
                    &seq.to_be_bytes(),
                ))
                .unwrap();
        }
        pub_stream
            .write_all(&publish_packet(1, false, Some(2), "live/q0", b"SENTINEL"))
            .unwrap();
        let (h, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);

        for (i, mut sub) in subs.into_iter().enumerate() {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut next_seq = 0usize;
            let mut saw_sentinel = false;
            // MQTT orders the QoS 0 stream independently of the QoS 1 sentinel.
            for _ in 0..=BURST {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "sub {i} in {mode}: drain deadline");
                sub.set_read_timeout(Some(remaining)).unwrap();
                let (hdr, body) = read_packet(&mut sub).unwrap_or_else(|error| {
                    panic!("sub {i} in {mode}: {next_seq}/{BURST} QoS 0, sentinel={saw_sentinel}: {error}")
                });
                assert_eq!(hdr & 0xf0, 0x30);
                let (qos, _, topic, pid, payload) = decode_v5_publish(hdr, &body);
                assert_eq!(topic, "live/q0");
                if qos == 1 {
                    assert_eq!(payload, b"SENTINEL");
                    assert!(!saw_sentinel, "sub {i} in {mode}: duplicate sentinel");
                    saw_sentinel = true;
                    send_ack(&mut sub, 0x40, pid.unwrap());
                } else {
                    assert_eq!(qos, 0);
                    assert_eq!(payload, next_seq.to_be_bytes(), "sub {i} in {mode}");
                    next_seq += 1;
                }
            }
            assert!(saw_sentinel, "sub {i} in {mode}: missing sentinel");
            assert_eq!(next_seq, BURST, "sub {i} in {mode}");
        }
    }
}

#[test]
fn sharded_churn_takeover_and_persistent_reconnect_replay() {
    let broker = Broker::start("churn-persist", "log", 2);
    let addr = broker.address;

    let (mut psub, present0) = connect_v5_opts(addr, "persist-sub", true, 300, None, None);
    assert!(!present0);
    subscribe_v5(&mut psub, 1, "persist/topic", 1);

    let mut pub_stream = connect_v5(addr, "persist-pub");
    // Phase 1: 20 live messages while connected
    for seq in 0..20usize {
        pub_stream
            .write_all(&publish_packet(
                1,
                false,
                Some((seq + 1) as u16),
                "persist/topic",
                &seq.to_be_bytes(),
            ))
            .unwrap();
        let (h, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);
        let (hdr, body) = read_packet(&mut psub).unwrap();
        let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
        assert_eq!(usize::from_be_bytes(payload[..8].try_into().unwrap()), seq);
        send_ack(&mut psub, 0x40, pid.unwrap());
    }
    // Clean disconnect preserving session (expiry=300)
    psub.write_all(&[0xe0, 0x00]).unwrap();
    drop(psub);

    // Phase 2: Publish 40 messages while offline + concurrent unrelated churn
    let stop = Arc::new(AtomicBool::new(false));
    let mut churners = Vec::new();
    for w in 0..3usize {
        let stop = Arc::clone(&stop);
        churners.push(thread::spawn(move || {
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let mut s = connect_v5(addr, &format!("sh-churn-{w}-{n}"));
                subscribe_v5(&mut s, 1, &format!("other/{w}/{n}"), 1);
                let _ = s.write_all(&[0xe0, 0x00]);
            }
        }));
    }
    for seq in 20..60usize {
        pub_stream
            .write_all(&publish_packet(
                1,
                false,
                Some((seq + 1) as u16),
                "persist/topic",
                &seq.to_be_bytes(),
            ))
            .unwrap();
        let (h, body) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);
        let reason = if body.len() >= 3 { body[2] } else { 0x00 };
        assert!(reason < 0x80, "refused during churn: {reason:#x}");
    }
    stop.store(true, Ordering::Relaxed);
    for h in churners {
        h.join().unwrap();
    }

    // Phase 3: Reconnect clean_start=false -> receive 20..60 in FIFO order
    let (mut psub2, present1) = connect_v5_opts(addr, "persist-sub", false, 300, None, None);
    assert!(present1, "expected session_present=true on reconnect");
    for expected in 20..60usize {
        let (hdr, body) = read_packet(&mut psub2).unwrap();
        assert_eq!(hdr & 0xf0, 0x30);
        let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
        let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
        assert_eq!(got, expected, "offline replay FIFO mismatch");
        send_ack(&mut psub2, 0x40, pid.unwrap());
    }

    // Phase 4: Takeover while connected -> old gets DISCONNECT 0x8e, new gets next live messages.
    // The PUBACKs of 20..60 were sent, not necessarily read by the broker
    // before the takeover closed their connection: those it had not read
    // are redelivered.
    takeover_then_live(addr, &mut pub_stream, psub2, 20);
}

/// A second connection takes the session `persist-sub` over from `old`,
/// which read 20..60 and acknowledged them; then 60..75 are published.
/// The deliveries whose PUBACK the broker had not read when the takeover
/// closed `old` are redelivered first (QoS 1, at least once): a suffix of
/// the replay, from `acked_from` at the earliest, in order, each once,
/// each with DUP set. Then each live message arrives once, in order,
/// without DUP.
fn takeover_then_live(
    addr: SocketAddr,
    pub_stream: &mut TcpStream,
    mut old: TcpStream,
    acked_from: usize,
) {
    let (mut new, present2) = connect_v5_opts(addr, "persist-sub", false, 300, None, None);
    assert!(present2);
    let (disc_hdr, disc_body) = read_packet(&mut old).unwrap();
    assert_eq!(disc_hdr, 0xe0, "expected DISCONNECT on taken-over peer");
    assert_eq!(disc_body.first().copied(), Some(0x8e));
    drop(old);

    // The next redelivery expected, once the first is seen.
    let mut redelivering: Option<usize> = None;
    for seq in 60..75usize {
        pub_stream
            .write_all(&publish_packet(
                1,
                false,
                Some((seq + 1) as u16),
                "persist/topic",
                &seq.to_be_bytes(),
            ))
            .unwrap();
        let (h, _) = read_packet(pub_stream).unwrap();
        assert_eq!(h, 0x40);
        loop {
            let (hdr, body) = read_packet(&mut new).unwrap();
            assert_eq!(hdr & 0xf0, 0x30);
            let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
            let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
            send_ack(&mut new, 0x40, pid.unwrap());
            if got < 60 {
                // A redelivery: only before the first live message.
                assert!(seq == 60, "redelivery of {got} after live messages");
                assert!(hdr & 0x08 != 0, "redelivery of {got} without DUP");
                let next = redelivering.unwrap_or(got);
                assert!(next >= acked_from, "{got} was never delivered");
                assert_eq!(got, next, "redeliveries out of order");
                redelivering = Some(got + 1);
                continue;
            }
            assert_eq!(got, seq, "live message out of order");
            assert!(hdr & 0x08 == 0, "live message {got} with DUP");
            if seq == 60 {
                assert!(
                    redelivering.is_none_or(|next| next == 60),
                    "redeliveries stopped at {redelivering:?}, not at the end of the replay"
                );
            }
            break;
        }
    }
}

/// The schedule `sharded_churn_takeover_and_persistent_reconnect_replay`
/// meets only when its takeover overtakes the broker's reading of the last
/// PUBACKs, made certain: the subscriber does not acknowledge 53..60
/// before the takeover. They are redelivered to the new connection, in
/// order, each once, with DUP, before the live messages.
#[test]
fn a_takeover_before_the_last_pubacks_redelivers_them_with_dup_in_order() {
    let broker = Broker::start("takeover-unacked", "log", 2);
    let addr = broker.address;
    let (mut psub, present0) = connect_v5_opts(addr, "persist-sub", true, 300, None, None);
    assert!(!present0);
    subscribe_v5(&mut psub, 1, "persist/topic", 1);
    psub.write_all(&[0xe0, 0x00]).unwrap();
    drop(psub);
    let mut pub_stream = connect_v5(addr, "persist-pub");
    for seq in 20..60usize {
        pub_stream
            .write_all(&publish_packet(
                1,
                false,
                Some((seq + 1) as u16),
                "persist/topic",
                &seq.to_be_bytes(),
            ))
            .unwrap();
        let (h, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);
    }
    let (mut psub2, present1) = connect_v5_opts(addr, "persist-sub", false, 300, None, None);
    assert!(present1);
    for expected in 20..60usize {
        let (hdr, body) = read_packet(&mut psub2).unwrap();
        let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
        assert_eq!(
            usize::from_be_bytes(payload[..8].try_into().unwrap()),
            expected
        );
        if expected < 53 {
            send_ack(&mut psub2, 0x40, pid.unwrap());
        }
    }
    let (mut psub3, present2) = connect_v5_opts(addr, "persist-sub", false, 300, None, None);
    assert!(present2);
    let (disc_hdr, _) = read_packet(&mut psub2).unwrap();
    assert_eq!(disc_hdr, 0xe0);
    drop(psub2);
    for expected in 53..60usize {
        let (hdr, body) = read_packet(&mut psub3).unwrap();
        let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
        let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
        assert_eq!(got, expected, "redeliveries out of order or lost");
        assert!(hdr & 0x08 != 0, "redelivery of {got} without DUP");
        send_ack(&mut psub3, 0x40, pid.unwrap());
    }
    for seq in 60..75usize {
        pub_stream
            .write_all(&publish_packet(
                1,
                false,
                Some((seq + 1) as u16),
                "persist/topic",
                &seq.to_be_bytes(),
            ))
            .unwrap();
        let (h, _) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(h, 0x40);
        let (hdr, body) = read_packet(&mut psub3).unwrap();
        let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
        assert_eq!(usize::from_be_bytes(payload[..8].try_into().unwrap()), seq);
        assert!(hdr & 0x08 == 0, "live message {seq} with DUP");
        send_ack(&mut psub3, 0x40, pid.unwrap());
    }
}

#[test]
fn sharded_malformed_puback_closes_only_offending_connection() {
    let broker = Broker::start("bad-puback", "log", 2);
    let addr = broker.address;

    let mut bad = connect_v5(addr, "bad-ack-sub");
    subscribe_v5(&mut bad, 1, "health/topic", 1);
    let mut good = connect_v5(addr, "good-ack-sub");
    subscribe_v5(&mut good, 1, "health/topic", 1);

    // Send malformed PUBACK with packet_id = 0 (protocol error / malformed packet)
    bad.write_all(&encode_packet(0x40, &[0x00, 0x00])).unwrap();
    // Expect DISCONNECT (0xe0) or immediate EOF
    if let Ok((hdr, _)) = read_packet(&mut bad) {
        assert_eq!(hdr, 0xe0, "expected DISCONNECT for malformed PUBACK");
    }

    // Good subscriber remains completely healthy.
    let mut pub_stream = connect_v5(addr, "health-pub");
    pub_stream
        .write_all(&publish_packet(1, false, Some(1), "health/topic", b"alive"))
        .unwrap();
    let (h, _) = read_packet(&mut pub_stream).unwrap();
    assert_eq!(h, 0x40);
    let (hdr, body) = read_packet(&mut good).unwrap();
    let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
    assert_eq!(payload, b"alive");
    send_ack(&mut good, 0x40, pid.unwrap());
}

/// The journal level whose store results name each commit.
const AUDIT: &[&str] = &["--event-level", "audit"];

/// The finishes of the deliveries acknowledged before each kill, and the
/// subscriber's detach before the publications it receives offline, are
/// awaited in the journal: the kill follows them, and the publications
/// meet a detached session.
fn run_sigkill_crash_recovery(mode: &str) {
    let dir = {
        let broker = Broker::start_with_args(&format!("kill-{mode}"), mode, 2, AUDIT);
        let addr = broker.address;

        let (mut sub, _) = connect_v5_opts(addr, "crash-sub", true, 300, None, None);
        subscribe_v5(&mut sub, 1, "crash/topic", 1);

        let mut pub_stream = connect_v5(addr, "crash-pub");
        let finished = broker.committed(0, "Finish");
        // Phase 1: Deliver and ACK 0..10 (finished by shard owner 1..=2)
        for seq in 0..10usize {
            pub_stream
                .write_all(&publish_packet(
                    1,
                    false,
                    Some((seq + 1) as u16),
                    "crash/topic",
                    &seq.to_be_bytes(),
                ))
                .unwrap();
            let (h, _) = read_packet(&mut pub_stream).unwrap();
            assert_eq!(h, 0x40);
            let (hdr, body) = read_packet(&mut sub).unwrap();
            let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
            assert_eq!(usize::from_be_bytes(payload[..8].try_into().unwrap()), seq);
            send_ack(&mut sub, 0x40, pid.unwrap());
        }
        // The ten finishes are committed before the subscriber leaves, and
        // its detach before the publications it must receive offline.
        broker.await_committed(0, "Finish", finished + 10);
        let detached = broker.committed(0, "SessionDetach");
        sub.write_all(&[0xe0, 0x00]).unwrap();
        drop(sub);
        broker.await_committed(0, "SessionDetach", detached + 1);

        // Phase 2: Publish 10..25 while subscriber is detached (committed by Coordinator owner 0)
        for seq in 10..25usize {
            pub_stream
                .write_all(&publish_packet(
                    1,
                    false,
                    Some((seq + 1) as u16),
                    "crash/topic",
                    &seq.to_be_bytes(),
                ))
                .unwrap();
            let (h, _) = read_packet(&mut pub_stream).unwrap();
            assert_eq!(h, 0x40);
        }

        // Hard SIGKILL!
        broker.kill_hard()
    };

    // Restart #1: --delivery-shards 2 -> verify 10..25 delivered, none of 0..10 redelivered!
    let dir2 = {
        let broker = Broker::spawn_with_args(dir.clone(), mode, 2, true, true, 1, AUDIT);
        let addr = broker.address;
        let (mut sub, present) = connect_v5_opts(addr, "crash-sub", false, 300, None, None);
        assert!(present, "session lost across SIGKILL in {mode}");
        let finished = broker.committed(1, "Finish");

        for expected in 10..25usize {
            let (hdr, body) = read_packet(&mut sub).unwrap();
            assert_eq!(hdr & 0xf0, 0x30);
            let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
            let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
            assert_eq!(got, expected, "post-SIGKILL replay mismatch in {mode}");
            send_ack(&mut sub, 0x40, pid.unwrap());
        }
        broker.await_committed(1, "Finish", finished + 15);
        let detached = broker.committed(1, "SessionDetach");
        sub.write_all(&[0xe0, 0x00]).unwrap();
        drop(sub);
        broker.await_committed(1, "SessionDetach", detached + 1);

        // Publish 25..35, then SIGKILL again to test cross-mode recovery (--delivery-shards 0)!
        let mut pub_stream = connect_v5(addr, "crash-pub-2");
        for seq in 25..35usize {
            pub_stream
                .write_all(&publish_packet(
                    1,
                    false,
                    Some((seq + 1) as u16),
                    "crash/topic",
                    &seq.to_be_bytes(),
                ))
                .unwrap();
            let (h, _) = read_packet(&mut pub_stream).unwrap();
            assert_eq!(h, 0x40);
        }
        broker.kill_hard()
    };

    // Restart #2: --delivery-shards 0 (cross-mode recovery from sharded store!)
    {
        let broker = Broker::spawn_in(dir2.clone(), mode, 0, true, false, 2);
        let addr = broker.address;
        let (mut sub, present) = connect_v5_opts(addr, "crash-sub", false, 300, None, None);
        assert!(present, "session lost across cross-mode SIGKILL in {mode}");

        for expected in 25..35usize {
            let (hdr, body) = read_packet(&mut sub).unwrap();
            assert_eq!(hdr & 0xf0, 0x30);
            let (_, _, _, pid, payload) = decode_v5_publish(hdr, &body);
            let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
            assert_eq!(
                got, expected,
                "cross-mode post-SIGKILL replay mismatch in {mode}"
            );
            send_ack(&mut sub, 0x40, pid.unwrap());
        }
    }
    let _ = Path::new(&dir);
}

#[test]
fn sharded_sigkill_crash_and_cross_mode_recovery_log_and_durable() {
    run_sigkill_crash_recovery("log");
    run_sigkill_crash_recovery("durable");
}

/// A start finds eleven messages of one session, read eight at a time: all have
/// their Packet Identifier but the eighth, and the last one holds the lowest that
/// the first eight leave. The client gets all of them, in their order.
///
/// So stands a store that failed to commit the claim of the eighth and committed
/// that of the last. Here the test takes the claim of the last one away, if it
/// had one, and gives it that of the eighth.
#[test]
fn a_start_gives_no_identifier_that_a_later_message_holds() {
    for shards in [0, 2] {
        let broker = Broker::start("later-identifier", "durable", shards);
        let address = broker.address;
        let mut subscriber = connect_v5_opts(address, "absent", true, 300, Some(10), None).0;
        subscribe_v5(&mut subscriber, 1, "later", 1);
        let mut publisher = connect_v5(address, "publisher");
        for number in 1..=11u8 {
            let publish = publish_packet(1, false, Some(number.into()), "later", &[number]);
            publisher.write_all(&publish).unwrap();
            assert_eq!(read_packet(&mut publisher).unwrap().0, 0x40);
        }
        for number in 1..=10u8 {
            let (first, body) = read_packet(&mut subscriber).unwrap();
            let (_, _, _, identifier, payload) = decode_v5_publish(first, &body);
            assert_eq!((identifier, payload), (Some(number.into()), vec![number]));
        }
        let directory = broker.kill_hard();

        let stored = rusqlite::Connection::open(directory.join("store.sqlite")).unwrap();
        let last = "DELETE FROM outbound WHERE packet_id = 11";
        stored.execute(last, []).unwrap();
        let moved = stored.execute(
            "UPDATE outbound SET (publication, idx) = (
                 SELECT publication, idx FROM obligations
                 WHERE publication NOT IN (SELECT publication FROM outbound)
             ) WHERE packet_id = 8",
            [],
        );
        assert_eq!(moved.unwrap(), 1);
        stored.close().unwrap();

        let broker = Broker::spawn_in(directory, "durable", shards, true, false, 1);
        let (mut subscriber, present) =
            connect_v5_opts(broker.address, "absent", false, 300, None, None);
        assert!(present);
        let mut got = Vec::new();
        while got.len() < 11 {
            let Ok((first, body)) = read_packet(&mut subscriber) else {
                break;
            };
            let (_, _, _, identifier, payload) = decode_v5_publish(first, &body);
            got.extend(payload);
            send_ack(&mut subscriber, 0x40, identifier.unwrap());
        }
        let all: Vec<u8> = (1..=11).collect();
        assert_eq!(got, all, "{shards} shards");
    }
}

#[test]
fn sharded_receipt_collection_under_sustained_fanout() {
    // Sustained 1:8 fan-out of 1,200 QoS 1 publications across 3 delivery
    // shards generates 9,600 shard FinishDelivery operations, forcing several
    // receipt collections on the shards and on the coordinator.
    let broker = Broker::start("receipt-wrap", "log", 3);
    let addr = broker.address;
    let total = 1_200usize;
    let n_subs = 8usize;

    let ready = Arc::new(AtomicUsize::new(0));
    let mut sub_handles = Vec::with_capacity(n_subs);
    for i in 0..n_subs {
        let ready = Arc::clone(&ready);
        sub_handles.push(thread::spawn(move || {
            let mut sub = connect_v5(addr, &format!("rc-sub-{i}"));
            subscribe_v5(&mut sub, 1, "rc/topic", 1);
            ready.fetch_add(1, Ordering::Release);
            let mut expected = 0usize;
            while expected < total {
                let (hdr, body) = read_packet(&mut sub).unwrap();
                assert_eq!(hdr & 0xf0, 0x30);
                let (_qos, _, _, pid, payload) = decode_v5_publish(hdr, &body);
                let got = usize::from_be_bytes(payload[..8].try_into().unwrap());
                assert_eq!(got, expected, "rc-sub-{i} FIFO mismatch");
                send_ack(&mut sub, 0x40, pid.unwrap());
                expected += 1;
            }
            let _ = sub.write_all(&[0xe0, 0x00]);
        }));
    }

    while ready.load(Ordering::Acquire) < n_subs {
        thread::sleep(Duration::from_millis(2));
    }

    let mut pub_stream = connect_v5(addr, "rc-pub");
    let window = 8usize;
    let mut sent = 0usize;
    let mut acked = 0usize;
    while acked < total {
        while sent < total && sent - acked < window {
            let pid = ((sent % 60_000) + 1) as u16;
            pub_stream
                .write_all(&publish_packet(
                    1,
                    false,
                    Some(pid),
                    "rc/topic",
                    &sent.to_be_bytes(),
                ))
                .unwrap();
            sent += 1;
        }
        let (hdr, body) = read_packet(&mut pub_stream).unwrap();
        assert_eq!(hdr, 0x40);
        let reason = if body.len() >= 3 { body[2] } else { 0x00 };
        assert!(
            reason < 0x80,
            "refused PUBACK during sustained fanout: {reason:#x}"
        );
        acked += 1;
    }

    for h in sub_handles {
        h.join().unwrap();
    }
}

/// The readiness line tells the operator that the sharded mode is
/// experimental, and says nothing of shards without them.
#[test]
fn the_readiness_line_marks_the_sharded_mode_experimental() {
    for shards in [0usize, 2] {
        let directory = std::env::temp_dir().join(format!(
            "mqttiumd-ready-line-{}-{shards}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .arg("--db")
            .arg(directory.join("store.sqlite"))
            .args(["--listen", "127.0.0.1:0"])
            .arg("--events")
            .arg(directory.join("events.jsonl"))
            .args(["--delivery-shards", &shards.to_string()])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(&directory);
        assert!(line.starts_with("mqttiumd ready "), "{line:?}");
        assert_eq!(
            line.contains("delivery_shards=2 experimental"),
            shards == 2,
            "{line:?}"
        );
        assert_eq!(line.contains("delivery_shards"), shards != 0, "{line:?}");
        // Without a setting of the I/O threads, shards keep the threaded
        // mode and a plain TCP listener without them is single-owner.
        let mode = if shards == 0 {
            "io=single-owner experimental (default for plain TCP)"
        } else {
            "io=threaded (default with delivery shards)"
        };
        assert!(line.contains(mode), "{line:?}");
    }
}

/// D7 audit parity: a successful QoS 1 PUBLISH write emits one `frame_written`
/// audit event matching the queued effect and wire byte count at both K=0 and K=1.
#[test]
fn qos1_write_emits_matching_frame_written_at_k0_and_k1() {
    for shards in [0usize, 1] {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-shards-frame-written-k{shards}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let broker = Broker::spawn_with_args(
            dir,
            "volatile",
            shards,
            false,
            false,
            0,
            &["--event-level", "audit"],
        );
        let addr = broker.address;
        let events_path = broker.directory.join("events-0.jsonl");

        let mut sub = connect_v5(addr, "fw-sub");
        subscribe_v5(&mut sub, 1, "audit/q1", 1);

        let mut pub_client = connect_v5(addr, "fw-pub");
        let payload = b"frame-written-parity";
        let wire = publish_packet(1, false, Some(7), "audit/q1", payload);
        pub_client.write_all(&wire).unwrap();
        let (ack_hdr, _) = read_packet(&mut pub_client).unwrap();
        assert_eq!(ack_hdr, 0x40, "K={shards}: expected PUBACK for publisher");

        let (hdr, body) = read_packet(&mut sub).unwrap();
        let (qos, _, topic, pid, got_payload) = decode_v5_publish(hdr, &body);
        assert_eq!(
            (qos, topic.as_str(), got_payload.as_slice()),
            (1, "audit/q1", payload.as_slice())
        );
        let out_pid = pid.expect("QoS 1 packet identifier");
        send_ack(&mut sub, 0x40, out_pid);
        // Round-trip a PINGREQ/PINGRESP so the socket write receipt is observed
        // and flushed to the audit journal before we inspect it.
        sub.write_all(&[0xc0, 0x00]).unwrap();
        let (ping_hdr, _) = read_packet(&mut sub).unwrap();
        assert_eq!(ping_hdr, 0xd0, "K={shards}: expected PINGRESP");

        let expected_bytes = encode_packet(hdr, &body).len() as u64;
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut publish_queued = Vec::new();
        let mut publish_written = Vec::new();
        while Instant::now() < deadline {
            let text = journal::journal_file_text(&events_path);
            let events: Vec<serde_json::Value> = text
                .lines()
                .filter_map(|line| serde_json::from_str(line).ok())
                .collect();
            publish_queued = events
                .iter()
                .filter(|e| e["kind"] == "frame_queued" && e["details"]["packet_kind"] == "PUBLISH")
                .cloned()
                .collect();
            publish_written = events
                .iter()
                .filter(|e| {
                    e["kind"] == "frame_written" && e["details"]["packet_kind"] == "PUBLISH"
                })
                .cloned()
                .collect();
            if !publish_queued.is_empty() && !publish_written.is_empty() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(
            publish_queued.len(),
            1,
            "K={shards}: expected exactly one PUBLISH frame_queued, got {publish_queued:?}"
        );
        assert_eq!(
            publish_written.len(),
            1,
            "K={shards}: expected exactly one PUBLISH frame_written, got {publish_written:?}"
        );
        assert_eq!(
            publish_written[0]["details"]["effect"], publish_queued[0]["details"]["effect"],
            "K={shards}: frame_written effect must match frame_queued"
        );
        assert_eq!(
            publish_written[0]["details"]["bytes"],
            serde_json::json!(expected_bytes),
            "K={shards}: frame_written bytes must match wire length"
        );
        assert_eq!(
            publish_written[0]["connection"], publish_queued[0]["connection"],
            "K={shards}: frame_written connection must match frame_queued"
        );
    }
}
