//! The per-session bound on queued messages (`max_queued_messages`), over
//! loopback TCP against the real executable started from a
//! `mosquitto.conf`, with a minimal MQTT 5 client written here.
//!
//! The bound is `max_queued_messages + 2 × W`, W the outgoing window of the
//! session's current connection (0 offline), as Mosquitto 2.1.4's totals:
//! - offline, `max_queued_messages 3`, five QoS 1 publications: the three
//!   oldest are kept, whatever the Receive Maximum the client will bring;
//! - a slow online client with Receive Maximum 2: 2 in flight + 5 = 7;
//! - every publisher is answered Success, the skipped receivers counted in
//!   `session_queue_dropped` records, at most one per session and interval:
//!   a count left pending is written when its interval ends, on a quiet
//!   broker too, or at an orderly stop;
//! - the counts are rebuilt from the store after a restart.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Option<Child>,
    addr: SocketAddr,
}

impl Broker {
    fn start(dir: &Path, limit: u32) -> Self {
        Self::start_with(dir, limit, 0)
    }

    /// `start` with `shards` delivery shards.
    fn start_with(dir: &Path, limit: u32, shards: usize) -> Self {
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {}\nlog_dest file {}\nmax_queued_messages {limit}\nmqttiumd_delivery_shards {shards}\n",
                dir.display(),
                dir.join("events.jsonl").display()
            ),
        )
        .unwrap();
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args(["-c", conf.to_str().unwrap()]);
        if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
            command.args(extra.split_whitespace());
        }
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn mqttiumd");
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("stdout"))
            .read_line(&mut line)
            .expect("read readiness");
        let addr = line
            .strip_prefix("mqttiumd ready ")
            .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap();
        Self {
            child: Some(child),
            addr,
        }
    }

    fn stop(mut self) {
        let mut child = self.child.take().expect("a running broker");
        let pid = nix::unistd::Pid::from_raw(child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "stopped cleanly ({status})");
                return;
            }
            assert!(Instant::now() < deadline, "the broker stops");
            std::thread::sleep(Duration::from_millis(10));
        }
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

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-queue-bound-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            return;
        }
    }
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    varint(body.len(), &mut out);
    out.extend_from_slice(body);
    out
}

fn utf8(s: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s);
}

/// One received packet: its first byte and its body.
fn read_packet(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    let (mut len, mut mult) = (0usize, 1usize);
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b)?;
        len += usize::from(b[0] & 0x7f) * mult;
        mult *= 128;
        if b[0] & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok((first[0], body))
}

/// The first complete packet in `bytes`: its first byte, its body and
/// the bytes it takes.
fn frame_in(bytes: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    let (mut len, mut mult, mut at) = (0usize, 1usize, 1usize);
    loop {
        let byte = *bytes.get(at)?;
        at += 1;
        len += usize::from(byte & 0x7f) * mult;
        mult *= 128;
        if byte & 0x80 == 0 {
            break;
        }
    }
    let body = bytes.get(at..at + len)?;
    Some((bytes[0], body.to_vec(), at + len))
}

struct Client {
    stream: TcpStream,
}

impl Client {
    /// An MQTT 5 connection; `clean` false resumes, a session kept an hour.
    fn connect(addr: SocketAddr, id: &[u8], clean: bool, receive_maximum: u16) -> (Self, bool) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut body = Vec::new();
        utf8(b"MQTT", &mut body);
        body.extend_from_slice(&[5, if clean { 0x02 } else { 0 }, 0, 60]);
        let mut props = vec![0x11];
        props.extend_from_slice(&3600u32.to_be_bytes());
        props.push(0x21);
        props.extend_from_slice(&receive_maximum.to_be_bytes());
        varint(props.len(), &mut body);
        body.extend_from_slice(&props);
        utf8(id, &mut body);
        stream.write_all(&packet(0x10, &body)).unwrap();
        let (first, connack) = read_packet(&mut stream).unwrap();
        assert_eq!(first, 0x20, "CONNACK");
        assert_eq!(connack[1], 0, "accepted");
        (Self { stream }, connack[0] & 1 == 1)
    }

    fn subscribe(&mut self, filter: &[u8]) {
        let mut body = vec![0, 1, 0];
        utf8(filter, &mut body);
        body.push(1);
        self.stream.write_all(&packet(0x82, &body)).unwrap();
        let (first, suback) = read_packet(&mut self.stream).unwrap();
        assert_eq!(first, 0x90, "SUBACK");
        assert_eq!(*suback.last().unwrap(), 1, "granted QoS 1");
    }

    /// A QoS 1 PUBLISH; the PUBACK's reason code.
    fn publish(&mut self, id: u16, topic: &[u8], payload: &[u8]) -> u8 {
        let mut body = Vec::new();
        utf8(topic, &mut body);
        body.extend_from_slice(&id.to_be_bytes());
        body.push(0);
        body.extend_from_slice(payload);
        self.stream.write_all(&packet(0x32, &body)).unwrap();
        let (first, ack) = read_packet(&mut self.stream).unwrap();
        assert_eq!(first, 0x40, "PUBACK");
        assert_eq!(&ack[..2], &id.to_be_bytes());
        ack.get(2).copied().unwrap_or(0)
    }

    /// The payloads of the PUBLISHes received, acknowledging each if `ack`:
    /// up to `bound` from now for `count` of them, then a `quiet` window
    /// that catches any extra one. Returns at once on an extra delivery or
    /// at the end of the connection; the quiet window ends only between two
    /// packets, a packet split by a pause is read whole. One deadline,
    /// `bound` plus `quiet`, covers every read.
    fn receive_at_least(
        &mut self,
        count: usize,
        bound: Duration,
        quiet: Duration,
        ack: bool,
    ) -> Vec<Vec<u8>> {
        let deadline = Instant::now() + bound;
        let last = deadline + quiet;
        let mut quiet_end = None;
        let mut bytes = Vec::new();
        let mut got = Vec::new();
        loop {
            while let Some((first, body, used)) = frame_in(&bytes) {
                bytes.drain(..used);
                if first & 0xf0 == 0x30 {
                    let tlen = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let mut i = 2 + tlen;
                    let id = [body[i], body[i + 1]];
                    i += 2;
                    let plen = usize::from(body[i]);
                    i += 1 + plen;
                    got.push(body[i..].to_vec());
                    if ack {
                        self.stream.write_all(&packet(0x40, &id)).unwrap();
                    }
                }
            }
            if got.len() > count {
                return got;
            }
            let now = Instant::now();
            if got.len() == count {
                let end = *quiet_end.get_or_insert(now + quiet);
                if now >= end && bytes.is_empty() {
                    return got;
                }
            } else if now >= deadline && bytes.is_empty() {
                return got;
            }
            assert!(now < last, "a packet left unfinished: {bytes:02x?}");
            let until = quiet_end.unwrap_or(deadline).min(last);
            let wait = until
                .saturating_duration_since(now)
                .clamp(Duration::from_millis(1), Duration::from_millis(50));
            self.stream.set_read_timeout(Some(wait)).unwrap();
            let mut buffer = [0u8; 4096];
            match self.stream.read(&mut buffer) {
                Ok(0) => return got,
                Ok(n) => bytes.extend_from_slice(&buffer[..n]),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(error) => panic!("the subscriber's read failed: {error}"),
            }
        }
    }

    fn disconnect(mut self) {
        let _ = self.stream.write_all(&[0xe0, 0]);
    }
}

fn payloads(range: std::ops::RangeInclusive<u8>) -> Vec<Vec<u8>> {
    range.map(|n| format!("m{n}").into_bytes()).collect()
}

fn dropped_records(dir: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|v| v["kind"] == "session_queue_dropped")
        .collect()
}

/// The connections the journal records closed.
fn closed_count(dir: &Path) -> usize {
    std::fs::read_to_string(dir.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter(|line| line.contains("\"kind\":\"connection_closed\""))
        .count()
}

/// Ends `client` with DISCONNECT and waits until the journal records its
/// connection closed: what follows meets its session offline. 30 s is a
/// watchdog only.
fn disconnect_and_await(client: Client, dir: &Path) {
    let before = closed_count(dir);
    client.disconnect();
    let deadline = Instant::now() + Duration::from_secs(30);
    while closed_count(dir) <= before {
        assert!(Instant::now() < deadline, "the connection was never closed");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// An offline session keeps the three oldest of five QoS 1 messages with
/// `max_queued_messages 3`, though the client will come back with Receive
/// Maximum 20; every publisher is answered Success; one journal record.
#[test]
fn an_offline_session_keeps_the_three_oldest_of_five() {
    let dir = temp_dir("offline");
    let broker = Broker::start(&dir, 3);
    let (sub, _) = Client::connect(broker.addr, b"slow", true, 20);
    let mut sub = sub;
    sub.subscribe(b"q/#");
    disconnect_and_await(sub, &dir);
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    for (n, payload) in payloads(1..=5).iter().enumerate() {
        assert_eq!(
            publisher.publish(n as u16 + 1, b"q/x", payload),
            0,
            "Success"
        );
    }
    let (mut sub, present) = Client::connect(broker.addr, b"slow", false, 20);
    assert!(present);
    let (bound, quiet) = (Duration::from_secs(20), Duration::from_millis(800));
    assert_eq!(sub.receive_at_least(3, bound, quiet, true), payloads(1..=3));
    // With room again, the next one arrives: what was read was the queue.
    assert_eq!(publisher.publish(6, b"q/x", b"m6"), 0);
    assert_eq!(sub.receive_at_least(1, bound, quiet, true), payloads(6..=6));
    broker.stop();
    // The first skip is written at once; the second, inside its interval,
    // at the stop.
    let records = dropped_records(&dir);
    assert_eq!(records.len(), 2, "{records:?}");
    assert_eq!(dropped_total(&dir), 2, "{records:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A slow online client with Receive Maximum 2 that acknowledges nothing
/// holds 2 in flight and 3 + 2 × 2 in all: it ends with 2 + 5. With
/// delivery shards, the completions reach the count through the shard.
fn slow_online_client(shards: usize) {
    let dir = temp_dir(&format!("online-{shards}"));
    let broker = Broker::start_with(&dir, 3, shards);
    let (mut sub, _) = Client::connect(broker.addr, b"slow", true, 2);
    sub.subscribe(b"q/#");
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    for (n, payload) in payloads(1..=10).iter().enumerate() {
        assert_eq!(publisher.publish(n as u16 + 1, b"q/x", payload), 0);
    }
    let (bound, quiet) = (Duration::from_secs(20), Duration::from_millis(800));
    assert_eq!(
        sub.receive_at_least(2, bound, quiet, false),
        payloads(1..=2)
    );
    // Acknowledged at last, the client receives the rest it was kept.
    let mut all = payloads(1..=2);
    for id in 1..=2u16 {
        sub.stream
            .write_all(&packet(0x40, &id.to_be_bytes()))
            .unwrap();
    }
    all.extend(sub.receive_at_least(5, bound, quiet, true));
    assert_eq!(all, payloads(1..=7));
    // Everything acknowledged: the session has room again.
    assert_eq!(publisher.publish(11, b"q/x", b"m11"), 0);
    assert_eq!(
        sub.receive_at_least(1, bound, quiet, true),
        [b"m11".to_vec()]
    );
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_slow_online_client_holds_the_limit_plus_twice_its_window() {
    slow_online_client(0);
}

#[test]
fn a_slow_online_client_holds_the_limit_plus_twice_its_window_with_shards() {
    slow_online_client(2);
}

/// The counts come back from the store: after a restart, an offline
/// session that held its three is still full.
#[test]
fn a_restart_rebuilds_the_counts() {
    let dir = temp_dir("restart");
    let broker = Broker::start(&dir, 3);
    let (mut sub, _) = Client::connect(broker.addr, b"slow", true, 20);
    sub.subscribe(b"q/#");
    disconnect_and_await(sub, &dir);
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    for (n, payload) in payloads(1..=3).iter().enumerate() {
        assert_eq!(publisher.publish(n as u16 + 1, b"q/x", payload), 0);
    }
    publisher.disconnect();
    broker.stop();
    let broker = Broker::start(&dir, 3);
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    assert_eq!(publisher.publish(4, b"q/x", b"m4"), 0, "Success");
    let (mut sub, present) = Client::connect(broker.addr, b"slow", false, 20);
    assert!(present);
    let (bound, quiet) = (Duration::from_secs(20), Duration::from_millis(800));
    assert_eq!(sub.receive_at_least(3, bound, quiet, true), payloads(1..=3));
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// An MQTT 5 connection, Clean Start, that carries a QoS 1 Will on
/// `topic`; dropping it without DISCONNECT publishes the Will.
fn connect_with_will(addr: SocketAddr, id: &[u8], topic: &[u8], payload: &[u8]) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = Vec::new();
    utf8(b"MQTT", &mut body);
    // Clean Start, Will, Will QoS 1; Keep Alive 60; no properties.
    body.extend_from_slice(&[5, 0x0e, 0, 60, 0]);
    utf8(id, &mut body);
    body.push(0);
    utf8(topic, &mut body);
    utf8(payload, &mut body);
    stream.write_all(&packet(0x10, &body)).unwrap();
    let (first, connack) = read_packet(&mut stream).unwrap();
    assert_eq!(first, 0x20, "CONNACK");
    assert_eq!(connack[1], 0, "accepted");
    stream
}

/// With delivery shards, a session that received and acknowledged as many
/// messages as its bound holds has room again for a Will: the completions
/// its shard reported are read where the Will chooses its receivers, as
/// for any publication.
#[test]
fn a_will_reaches_a_session_that_acknowledged_up_to_its_bound_with_shards() {
    let dir = temp_dir("will-shards");
    let broker = Broker::start_with(&dir, 3, 2);
    let (mut sub, _) = Client::connect(broker.addr, b"full", true, 2);
    sub.subscribe(b"q/#");
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    let (bound, quiet) = (Duration::from_secs(20), Duration::from_millis(800));
    // The bound of the session: 3 + 2 × 2.
    for (n, payload) in payloads(1..=7).iter().enumerate() {
        assert_eq!(publisher.publish(n as u16 + 1, b"q/x", payload), 0);
    }
    assert_eq!(sub.receive_at_least(7, bound, quiet, true), payloads(1..=7));
    drop(connect_with_will(broker.addr, b"dying", b"q/will", b"gone"));
    assert_eq!(
        sub.receive_at_least(1, bound, quiet, true),
        [b"gone".to_vec()],
        "the Will skipped a session that acknowledged everything"
    );
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// The copies the bound dropped, summed over the journal's records.
fn dropped_total(dir: &Path) -> u64 {
    dropped_records(dir)
        .iter()
        .map(|record| record["details"]["dropped"].as_u64().unwrap_or(0))
        .sum()
}

/// Waits up to `bound` for the journal to count `total` dropped copies.
fn wait_dropped_total(dir: &Path, total: u64, bound: Duration) -> u64 {
    let deadline = Instant::now() + bound;
    loop {
        let seen = dropped_total(dir);
        if seen >= total || Instant::now() >= deadline {
            return seen;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// An offline session with `max_queued_messages 1` that holds its one
/// message, then two more publications, each answered before the next: the
/// first drop is written at once, the second within the same interval is
/// pending. Returns the broker, its directory and the publisher.
fn two_drops_within_the_interval(name: &str) -> (Broker, PathBuf, Client) {
    let dir = temp_dir(name);
    let broker = Broker::start(&dir, 1);
    let (mut sub, _) = Client::connect(broker.addr, b"full", true, 20);
    sub.subscribe(b"q/#");
    disconnect_and_await(sub, &dir);
    let (mut publisher, _) = Client::connect(broker.addr, b"pub", true, 20);
    assert_eq!(publisher.publish(1, b"q/x", b"m1"), 0);
    assert_eq!(publisher.publish(2, b"q/x", b"m2"), 0);
    assert_eq!(
        wait_dropped_total(&dir, 1, Duration::from_secs(5)),
        1,
        "the first drop is written at once"
    );
    assert_eq!(publisher.publish(3, b"q/x", b"m3"), 0);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        dropped_total(&dir),
        1,
        "the second drop waits for the end of the interval"
    );
    (broker, dir, publisher)
}

/// The pending count is written when its interval ends, though nothing
/// else happens on the broker: its due time bounds the coordinator's wait.
#[test]
fn a_pending_dropped_count_is_written_at_the_end_of_its_interval_without_traffic() {
    let (broker, dir, publisher) = two_drops_within_the_interval("dropped-quiet");
    // The interval is 10 s from the first record; nothing is sent meanwhile.
    assert_eq!(
        wait_dropped_total(&dir, 2, Duration::from_secs(16)),
        2,
        "the pending count is written once its interval ends: {:?}",
        dropped_records(&dir)
    );
    assert_eq!(dropped_records(&dir).len(), 2);
    drop(publisher);
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// An orderly stop inside the interval writes the pending count.
#[test]
fn an_orderly_stop_writes_the_pending_dropped_count() {
    let (broker, dir, publisher) = two_drops_within_the_interval("dropped-stop");
    drop(publisher);
    broker.stop();
    assert_eq!(
        dropped_total(&dir),
        2,
        "the stop wrote the pending count: {:?}",
        dropped_records(&dir)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
