//! Directives of `mosquitto.conf` that change what the wire sees, against
//! the real executable over loopback TCP, with bytes written here:
//! `max_packet_size` (announced to MQTT 5 clients, applied to every
//! client, as Mosquitto 2.1.4 does), the per-listener `max_connections`
//! and `message_size_limit`.
#![cfg(target_os = "linux")]

use crate::support::{Broker, read_packet};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

fn start_broker(dir: &Path, extra: &str) -> Broker {
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        format!(
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence false\nlog_dest file {}\n{extra}",
            dir.join("events.jsonl").display()
        ),
    )
    .unwrap();
    Broker::start(
        std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()]),
    )
}

fn temp_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("mqttiumd-directives-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A CONNECT of `level` (5 or 4) and its CONNACK's body.
fn connect(addr: SocketAddr, id: &[u8], level: u8) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', level, 0x02, 0, 60];
    if level == 5 {
        body.push(0);
    }
    body.extend_from_slice(&(id.len() as u16).to_be_bytes());
    body.extend_from_slice(id);
    let mut packet = vec![0x10, body.len() as u8];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    let (first, connack) = read_packet(&mut stream).unwrap();
    assert_eq!(first, 0x20, "CONNACK");
    (stream, connack)
}

/// The Maximum Packet Size property of an MQTT 5 CONNACK body.
fn announced_maximum(connack: &[u8]) -> Option<u32> {
    let (mut i, end) = (3, 3 + usize::from(connack[2]));
    while i < end {
        let id = connack[i];
        i += 1;
        let len = match id {
            0x21 | 0x22 => 2,
            0x27 | 0x11 => 4,
            _ => 1,
        };
        if id == 0x27 {
            return Some(u32::from_be_bytes(connack[i..i + 4].try_into().unwrap()));
        }
        i += len;
    }
    None
}

/// A QoS 1 PUBLISH of `payload` bytes.
fn big_publish(level: u8, payload: usize) -> Vec<u8> {
    let mut body = vec![0, 1, b't', 0, 7];
    if level == 5 {
        body.push(0);
    }
    body.extend(std::iter::repeat_n(b'x', payload));
    let mut packet = vec![0x32];
    if body.len() < 128 {
        packet.push(body.len() as u8);
    } else {
        packet.extend_from_slice(&[(body.len() % 128) as u8 | 0x80, (body.len() / 128) as u8]);
    }
    packet.extend_from_slice(&body);
    packet
}

/// A client that takes nothing of what it is sent is closed at
/// `mqttiumd_write_timeout`; one that reads a little at a time, though it
/// takes longer in all, is not and reads everything.
#[test]
fn a_client_is_closed_when_it_takes_nothing_not_when_it_is_slow() {
    const PAYLOAD: usize = 1_000_000;
    let dir = temp_dir("write-timeout");
    let broker = start_broker(&dir, "mqttiumd_write_timeout 3\n");
    let subscriber = |id: &[u8]| {
        let (mut stream, _) = connect(broker.addr, id, 4);
        // Small, so that the sockets hold less than what is sent; with 4 KiB
        // the loopback itself takes minutes, and is seconds without a byte.
        socket2::SockRef::from(&stream)
            .set_recv_buffer_size(65_536)
            .unwrap();
        stream.write_all(&[0x82, 6, 0, 1, 0, 1, b't', 0]).unwrap();
        assert_eq!(read_packet(&mut stream).unwrap().0, 0x90, "SUBACK");
        stream
    };
    let (mut slow, silent) = (subscriber(b"slow"), subscriber(b"silent"));
    let (mut publisher, _) = connect(broker.addr, b"publisher", 4);
    // Ten PUBLISH at QoS 0: more than the sockets hold.
    let length = PAYLOAD + 3;
    let mut publish = vec![0x30];
    publish.extend(
        (0..3).map(|at| ((length >> (7 * at)) & 0x7f) as u8 | if at < 2 { 0x80 } else { 0 }),
    );
    publish.extend_from_slice(&[0, 1, b't']);
    publish.resize(4 + length, b'x');
    let started = std::time::Instant::now();
    for _ in 0..10 {
        publisher.write_all(&publish).unwrap();
    }
    let mut left = 10 * publish.len();
    let mut part = vec![0u8; publish.len() / 4];
    while left > 0 {
        let count = slow.read(&mut part).expect("the slow client is served");
        assert!(count > 0, "closed, {left} bytes left");
        left -= count;
        // About five seconds in all.
        std::thread::sleep(Duration::from_secs(5) * count as u32 / (10 * publish.len()) as u32);
    }
    let took = started.elapsed();
    assert!(took > Duration::from_secs(4), "read in {took:?}");
    // The silent client's time counts from the last byte its sockets took.
    let end = std::time::Instant::now() + Duration::from_secs(20);
    let closed = loop {
        let journal = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        let closed: Vec<_> = journal
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|record| record["kind"] == "connection_closed")
            .map(|record| record["details"]["code"].clone())
            .collect();
        if !closed.is_empty() || std::time::Instant::now() > end {
            break closed;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(closed, ["write_timeout"]);
    drop((silent, slow, publisher, broker));
    let _ = std::fs::remove_dir_all(&dir);
}

/// `max_packet_size 100` is announced to an MQTT 5 client; a larger packet
/// from it is answered DISCONNECT 0x95 and the connection closed; an MQTT
/// 3.1.1 client's connection is closed (Mosquitto 2.1.4, run R13).
#[test]
fn max_packet_size_is_announced_and_applied_to_every_client() {
    let dir = temp_dir("max-packet");
    let broker = start_broker(&dir, "max_packet_size 100\n");
    let (mut v5, connack) = connect(broker.addr, b"v5", 5);
    assert_eq!(announced_maximum(&connack), Some(100));
    v5.write_all(&big_publish(5, 200)).unwrap();
    let (first, body) = read_packet(&mut v5).expect("a DISCONNECT");
    assert_eq!((first, body.first().copied()), (0xe0, Some(0x95)));
    assert!(read_packet(&mut v5).is_err(), "closed");
    let (mut v311, _) = connect(broker.addr, b"v311", 4);
    v311.write_all(&big_publish(4, 200)).unwrap();
    assert!(read_packet(&mut v311).is_err(), "closed without an answer");
    // A packet within the limit is served.
    let (mut small, _) = connect(broker.addr, b"small", 5);
    small.write_all(&big_publish(5, 20)).unwrap();
    let (first, _) = read_packet(&mut small).unwrap();
    assert_eq!(first, 0x40, "PUBACK");
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `max_packet_size` is announced in every MQTT 5 success CONNACK: with
/// the ClientID the client gave, and with the one assigned to a client
/// that gave none (the CONNACK then also carries it, 0x12), as Mosquitto
/// 2.1.4 announces it both times. The MQTT 3.1.1 CONNACK carries nothing.
#[test]
fn max_packet_size_is_announced_with_an_assigned_client_id() {
    let dir = temp_dir("max-packet-assigned");
    let broker = start_broker(&dir, "max_packet_size 102400\n");
    let (_given, connack) = connect(broker.addr, b"probe", 5);
    assert_eq!(announced_maximum(&connack), Some(102_400), "given ClientID");
    let (_assigned, connack) = connect(broker.addr, b"", 5);
    assert!(
        connack.windows(5).any(|w| w == b"auto-"),
        "an identifier is assigned: {connack:02x?}"
    );
    assert_eq!(
        announced_maximum(&connack),
        Some(102_400),
        "assigned ClientID"
    );
    for id in [&b"legacy"[..], b""] {
        let (_legacy, connack) = connect(broker.addr, id, 4);
        assert_eq!(connack, [0, 0], "MQTT 3.1.1 CONNACK");
    }
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A PUBLISH of `payload` bytes on `s/t`, with the identifier `id` above
/// QoS 0.
fn sized_publish(level: u8, qos: u8, id: u8, payload: usize) -> Vec<u8> {
    let mut body = vec![0, 3, b's', b'/', b't'];
    if qos > 0 {
        body.extend_from_slice(&[0, id]);
    }
    if level == 5 {
        body.push(0);
    }
    body.extend(std::iter::repeat_n(b'x', payload));
    let mut packet = vec![0x30 | (qos << 1), body.len() as u8];
    packet.extend_from_slice(&body);
    packet
}

/// A message over `message_size_limit` reaches nobody, and its client keeps
/// its connection at both levels: MQTT 5 reads Quota exceeded, MQTT 3.1.1,
/// which has no code for it, the plain acknowledgement. The journal at `audit`
/// names each message refused. A message of exactly the limit passes.
#[test]
fn a_message_over_the_size_limit_is_answered_and_dropped_and_its_client_stays() {
    let dir = temp_dir("message-size");
    let directives = "message_size_limit 50\nmqttiumd_event_level audit\n";
    let broker = start_broker(&dir, directives);
    let (mut reader, _) = connect(broker.addr, b"reader", 5);
    reader
        .write_all(&[0x82, 9, 0, 1, 0, 0, 3, b's', b'/', b't', 0])
        .unwrap();
    assert_eq!(read_packet(&mut reader).unwrap().0, 0x90, "SUBACK");
    for level in [5, 4] {
        let (mut client, _) = connect(broker.addr, &[b'c', level + b'0'], level);
        let mut answer = |sent: &[u8]| {
            client.write_all(sent).unwrap();
            read_packet(&mut client).expect("an answer, and the connection stays")
        };
        let refused: &[u8] = if level == 5 { &[0x97] } else { &[] };
        assert_eq!(
            answer(&sized_publish(level, 1, 1, 51)),
            (0x40, [&[0, 1], refused].concat())
        );
        assert_eq!(
            answer(&sized_publish(level, 2, 2, 51)),
            (0x50, [&[0, 2], refused].concat())
        );
        if level == 4 {
            assert_eq!(answer(&[0x62, 2, 0, 2]), (0x70, vec![0, 2]));
        }
        // At QoS 0 nothing answers but the PINGREQ behind it.
        let quiet = [sized_publish(level, 0, 0, 51), vec![0xc0, 0]].concat();
        assert_eq!(answer(&quiet), (0xd0, vec![]));
        assert_eq!(answer(&sized_publish(level, 1, 3, 50)), (0x40, vec![0, 3]));
        // The first message the reader gets is the one within the limit.
        let (_, delivered) = read_packet(&mut reader).unwrap();
        assert_eq!(delivered.len(), 5 + 1 + 50, "level {level}");
    }
    drop(broker);
    let journal = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
    let refused: Vec<_> = journal
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|row| row["kind"] == "publish_refused")
        .map(|row| row["details"].clone())
        .collect();
    let one = |qos: u8| {
        serde_json::json!({
            "cause": "message_size_limit", "qos": qos, "topic": "s/t",
            "payload_bytes": "51", "limit_bytes": "50",
        })
    };
    assert_eq!(refused, [one(1), one(2), one(0), one(1), one(2), one(0)]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// At the default level of the journal the messages over
/// `message_size_limit` are counted: a client that sends nothing else does
/// not turn the file over.
#[test]
fn the_messages_over_the_size_limit_are_counted_and_not_written_one_by_one() {
    let dir = temp_dir("message-size-counted");
    let broker = start_broker(&dir, "message_size_limit 50\nmqttiumd_event_level ops\n");
    let (mut client, _) = connect(broker.addr, b"sensor", 4);
    let sent = [sized_publish(4, 0, 0, 51).repeat(20), vec![0xc0, 0]].concat();
    client.write_all(&sent).unwrap();
    assert_eq!(read_packet(&mut client).unwrap(), (0xd0, vec![]));
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut counted = 0;
    while counted < 20 {
        assert!(std::time::Instant::now() < deadline, "{counted} counted");
        std::thread::sleep(Duration::from_millis(50));
        let journal = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        let rows = (journal.lines())
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .collect::<Vec<_>>();
        assert!(rows.iter().all(|row| row["kind"] != "publish_refused"));
        counted = (rows.iter())
            .filter_map(|row| row["details"]["counts"]["publish_refused"].as_str())
            .map(|count| count.parse::<u32>().unwrap())
            .sum();
    }
    assert_eq!(counted, 20);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `pid_file` holds the broker's process identifier while it runs and is
/// removed when it stops; a path it cannot write refuses to start, naming
/// the path.
#[test]
fn pid_file_is_written_and_removed() {
    let dir = temp_dir("pid");
    let pid_path = dir.join("m.pid");
    let mut broker = start_broker(&dir, &format!("pid_file {}\n", pid_path.display()));
    let written = std::fs::read_to_string(&pid_path).expect("the pid file exists");
    assert_eq!(written, format!("{}\n", broker.child.id()));
    let pid = nix::unistd::Pid::from_raw(broker.child.id() as i32);
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).unwrap();
    assert!(broker.child.wait().unwrap().success());
    assert!(!pid_path.exists(), "removed at exit");

    let conf = dir.join("refused.conf");
    let unwritable = dir.join("missing-dir").join("m.pid");
    std::fs::write(
        &conf,
        format!(
            "listener 0 127.0.0.1\nallow_anonymous true\npersistence false\nlog_dest file {}\npid_file {}\n",
            dir.join("refused.jsonl").display(),
            unwritable.display()
        ),
    )
    .unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(&unwritable.display().to_string()),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `ready` record states the budgets in force: a broker under a
/// CONNECT budget and a partial-packet time other than their defaults
/// reports those, in milliseconds.
#[test]
fn the_ready_record_states_the_configured_budgets() {
    let dir = temp_dir("ready-budgets");
    let broker = start_broker(
        &dir,
        "mqttiumd_connect_timeout 7\nmqttiumd_partial_packet_timeout 9\nmqttiumd_write_timeout 11\n",
    );
    let journal = dir.join("events.jsonl");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let ready = loop {
        let text = std::fs::read_to_string(&journal).unwrap_or_default();
        if let Some(record) = text
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|record| record["kind"] == "ready")
        {
            break record;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no ready record in {}",
            journal.display()
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(ready["details"]["connect_ms"], 7000, "{ready}");
    assert_eq!(ready["details"]["partial_packet_ms"], 9000, "{ready}");
    assert_eq!(ready["details"]["write_ms"], 11_000, "{ready}");
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A message on a topic that the access rules keep from its client reaches
/// nobody and nothing tells an MQTT 3.1.1 client: the journal counts it, and at
/// `audit` names its topic.
#[test]
fn a_message_the_access_rules_refuse_is_in_the_journal() {
    for level in ["ops", "audit"] {
        let dir = temp_dir(&format!("access-refused-{level}"));
        std::fs::write(dir.join("acl"), "topic read s/t\n").unwrap();
        let extra = format!("acl_file acl\nmqttiumd_event_level {level}\n");
        let broker = start_broker(&dir, &extra);
        for version in [4, 5] {
            let (mut client, _) = connect(broker.addr, b"sensor", version);
            let sent = [0, 1, 2].map(|qos| sized_publish(version, qos, qos + 1, 5));
            client.write_all(&sent.concat()).unwrap();
            assert_eq!(read_packet(&mut client).unwrap().0, 0x40);
            assert_eq!(read_packet(&mut client).unwrap().0, 0x50);
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let (rows, counted) = loop {
            let journal = crate::journal::journal_file_text(dir.join("events.jsonl"));
            let rows: Vec<serde_json::Value> = journal
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let counted: u32 = (rows.iter())
                .filter_map(|row| row["details"]["counts"]["publish_refused"].as_str())
                .map(|count| count.parse::<u32>().unwrap())
                .sum();
            let written = |row: &&serde_json::Value| row["kind"] == "publish_refused";
            let written: Vec<_> = (rows.iter().filter(written))
                .map(|row| row["details"].clone())
                .collect();
            if counted as usize + written.len() >= 6 {
                break (written, counted);
            }
            assert!(std::time::Instant::now() < deadline, "{level}: {journal}");
            std::thread::sleep(Duration::from_millis(50));
        };
        if level == "ops" {
            assert_eq!((rows.len(), counted), (0, 6));
        } else {
            let one = |qos: u8| serde_json::json!({"cause": "not_authorized", "qos": qos, "topic": "s/t"});
            assert_eq!(rows, [one(0), one(1), one(2), one(0), one(1), one(2)]);
        }
        drop(broker);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
