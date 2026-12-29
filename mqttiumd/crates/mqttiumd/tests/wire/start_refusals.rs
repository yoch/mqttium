//! A refusal to start says why, alone: the command-line usage text follows
//! only an error of the command line itself, never a refusal that comes
//! from the configuration file, the store or a start-up check. What nothing
//! but a correction can help exits with status 78; the rest exits with
//! status 2, and may pass at the next start.

use crate::support::{Broker, packet, read_packet, text};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-start-refusals-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn start(args: &[&str]) -> (i32, String) {
    let Output { status, stderr, .. } = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(args)
        .output()
        .unwrap();
    (
        status.code().unwrap_or(-1),
        String::from_utf8_lossy(&stderr).into_owned(),
    )
}

/// A directive the broker does not run refuses the start from the
/// configuration file: the message names it, no usage text follows.
#[test]
fn a_configuration_refusal_prints_its_message_alone() {
    let dir = temp_dir("config");
    let conf = dir.join("bridge.conf");
    std::fs::write(
        &conf,
        "listener 0 127.0.0.1\nallow_anonymous true\nconnection upstream\naddress 127.0.0.1:1\n",
    )
    .unwrap();
    let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
    assert_eq!(code, 78, "{stderr}");
    assert!(stderr.contains("configuration refused"), "{stderr}");
    assert!(stderr.contains("connection"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An access file that cannot be read refuses the start: the message
/// alone.
#[test]
fn an_unreadable_access_file_prints_its_message_alone() {
    let dir = temp_dir("acl");
    let conf = dir.join("acl.conf");
    std::fs::write(
        &conf,
        format!(
            "listener 0 127.0.0.1\nallow_anonymous true\nacl_file {}\n",
            dir.join("no-such-acl").display()
        ),
    )
    .unwrap();
    let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
    assert_eq!(code, 78, "{stderr}");
    assert!(stderr.contains("no-such-acl"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store that must exist and does not refuses the start: the message
/// alone.
#[test]
fn a_store_refusal_prints_its_message_alone() {
    let dir = temp_dir("store");
    let missing = dir.join("missing.sqlite");
    let (code, stderr) = start(&[
        "--existing-db",
        missing.to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
    ]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("refused"), "{stderr}");
    assert!(!stderr.contains("usage:"), "{stderr}");
    assert!(!missing.exists(), "the refused store was created");
    let _ = std::fs::remove_dir_all(&dir);
}

/// An error of the command line itself is followed by the usage text.
#[test]
fn a_command_line_error_prints_the_usage() {
    let (code, stderr) = start(&["--no-such-option", "x"]);
    assert_eq!(code, 78, "{stderr}");
    assert!(stderr.contains("unknown or unavailable option"), "{stderr}");
    assert!(stderr.contains("usage: mqttiumd"), "{stderr}");
}

/// The options of a broker on the store at `db`, whose stored messages may
/// take `limit`.
fn limited(db: &Path, mode: &str, limit: &str) -> Vec<String> {
    let events = db.with_extension("jsonl");
    let _ = std::fs::remove_file(&events);
    let mut args = vec![
        ("--db", db.to_str().unwrap()),
        ("--listen", "127.0.0.1:0"),
        ("--events", events.to_str().unwrap()),
        ("--storage-mode", mode),
        ("--stored-messages-limit", limit),
    ];
    if mode == "volatile" {
        // Its image is what a later run opens.
        args.push(("--snapshot-interval", "3600"));
    }
    args.iter()
        .flat_map(|(name, value)| [(*name).to_owned(), (*value).to_owned()])
        .collect()
}

/// The details of the journal's first record of `kind`.
fn details(db: &Path, kind: &str) -> serde_json::Value {
    let text = std::fs::read_to_string(db.with_extension("jsonl")).unwrap();
    text.lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|record| record["kind"] == kind)
        .unwrap_or_else(|| panic!("no {kind} in {text}"))["details"]
        .clone()
}

struct RetainedSession {
    broker: Broker,
    client: TcpStream,
}

impl RetainedSession {
    /// A broker that serves a store, and a client connected to it.
    fn start(args: &[String]) -> Self {
        Self::run(Command::new(env!("CARGO_BIN_EXE_mqttiumd")).args(args))
    }

    fn run(command: &mut Command) -> Self {
        let broker = Broker::start(command);
        let mut client = TcpStream::connect(broker.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        client
            .write_all(b"\x10\x0d\0\x04MQTT\x04\x02\0\0\0\x01c")
            .unwrap();
        let mut connack = [0; 4];
        client.read_exact(&mut connack).unwrap();
        assert_eq!(connack, [0x20, 2, 0, 0]);
        Self { broker, client }
    }

    /// Has the broker store a retained message of `length` bytes on `topic`.
    fn retain(&mut self, topic: u8, length: usize) {
        let mut packet = vec![0x33];
        let mut rest = 5 + length;
        while rest >= 128 {
            packet.push(rest as u8 | 0x80);
            rest >>= 7;
        }
        packet.push(rest as u8);
        packet.extend([0, 1, topic, 0, topic]);
        packet.resize(packet.len() + length, b'r');
        self.client.write_all(&packet).unwrap();
        let mut puback = [0; 4];
        self.client.read_exact(&mut puback).unwrap();
        assert_eq!(puback, [0x40, 2, 0, topic]);
    }

    /// The retained messages a new subscription is sent, by their size.
    fn retained(&mut self, count: usize) -> Vec<usize> {
        self.client
            .write_all(&[0x82, 6, 0, 9, 0, 1, b'#', 0])
            .unwrap();
        let mut suback = [0; 5];
        self.client.read_exact(&mut suback).unwrap();
        assert_eq!(suback, [0x90, 3, 0, 9, 0]);
        let mut sizes = Vec::new();
        for _ in 0..count {
            let mut byte = [0; 1];
            self.client.read_exact(&mut byte).unwrap();
            assert_eq!(byte[0], 0x31, "a retained PUBLISH");
            let (mut length, mut shift) = (0, 0);
            loop {
                self.client.read_exact(&mut byte).unwrap();
                length |= usize::from(byte[0] & 0x7f) << shift;
                shift += 7;
                if byte[0] < 0x80 {
                    break;
                }
            }
            self.client.read_exact(&mut vec![0; length]).unwrap();
            sizes.push(length - 3);
        }
        sizes
    }

    /// Stops the broker as a service manager does.
    fn stop(mut self) {
        let pid = nix::unistd::Pid::from_raw(i32::try_from(self.broker.child.id()).unwrap());
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM).unwrap();
        assert!(self.broker.child.wait().unwrap().success());
    }
}

/// A store holds more than the limit of a later run: that start is refused,
/// names the limit and what is held, and the store serves again under a
/// limit that has room for it.
#[test]
fn a_store_over_the_limit_of_the_run_is_refused_and_opens_again() {
    // Each has its payload, its topic, the ClientID of its publisher and 1,280.
    const HELD: usize = 2 * (900_000 + 1 + 1 + 1_280);
    for mode in ["durable", "log", "volatile"] {
        let dir = temp_dir(&format!("limit-{mode}"));
        let db = dir.join("store.sqlite");
        let mut broker = RetainedSession::start(&limited(&db, mode, "4M"));
        broker.retain(b'a', 900_000);
        broker.retain(b'b', 900_000);
        broker.stop();
        assert_eq!(
            details(&db, "stored_messages_limit")["stored_bytes"],
            "3728271"
        );

        let args = limited(&db, mode, "1M");
        let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(code, 78, "{mode}: {stderr}");
        assert!(stderr.contains("store_over_limit"), "{mode}: {stderr}");
        assert!(!stderr.contains("usage:"), "{mode}: {stderr}");
        assert_eq!(
            details(&db, "startup_or_runtime_refused"),
            serde_json::json!({
                "code": "store_over_limit",
                "limit": "stored_bytes",
                "held": HELD.to_string(),
                "allowed": "932068",
                "setting": "mqttiumd_stored_messages_limit",
            }),
            "{mode}"
        );

        // Another limit, that has room for it.
        let mut broker = RetainedSession::start(&limited(&db, mode, "4000K"));
        assert_eq!(broker.retained(2), [900_000, 900_000], "{mode}");
        broker.stop();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A count of a later run below what a store holds: the refusal names the
/// directive to raise, the store as it was opens again, and a limit it is
/// within lets it open too.
#[test]
fn a_store_over_a_count_of_the_run_names_the_setting_to_raise() {
    for mode in ["durable", "log", "volatile"] {
        let dir = temp_dir(&format!("count-{mode}"));
        let db = dir.join("store.sqlite");
        let conf = dir.join("mosquitto.conf");
        let under = |line: &str| {
            std::fs::write(&conf, format!("allow_anonymous true\n{line}\n")).unwrap();
            let mut args = vec!["-c".to_owned(), conf.to_str().unwrap().to_owned()];
            args.extend(limited(&db, mode, "4M"));
            args
        };
        let mut broker = RetainedSession::start(&under(""));
        for topic in b'a'..=b'c' {
            broker.retain(topic, 1);
        }
        broker.stop();

        let args = under("mqttiumd_max_retained_messages 2");
        let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(code, 78, "{mode}: {stderr}");
        assert!(
            stderr.contains("mqttiumd_max_retained_messages"),
            "{mode}: {stderr}"
        );
        assert_eq!(
            details(&db, "startup_or_runtime_refused"),
            serde_json::json!({
                "code": "store_over_limit",
                "limit": "max_retained_topics",
                "held": "3",
                "allowed": "2",
                "setting": "mqttiumd_max_retained_messages",
            }),
            "{mode}"
        );

        for line in ["mqttiumd_max_retained_messages 3", ""] {
            let mut broker = RetainedSession::start(&under(line));
            assert_eq!(broker.retained(3), [1, 1, 1], "{mode}: {line}");
            broker.stop();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Opens the session `id`, which stays after its connection: the stream, and
/// whether the broker had it.
fn persistent(broker: &Broker, id: &str) -> (TcpStream, bool) {
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut body = Vec::new();
    text("MQTT", &mut body);
    body.extend([4, 0, 0, 0]);
    text(id, &mut body);
    stream.write_all(&packet(0x10, &body)).unwrap();
    let (first, connack) = read_packet(&mut stream).unwrap();
    assert_eq!((first, connack[1]), (0x20, 0), "the CONNACK of {id}");
    (stream, connack[0] == 1)
}

/// The clients that no configuration writes are never fewer than in the last
/// run on the store, whose number a start says when it is the larger; those
/// that are written are what is written, and refuse a store of more.
#[test]
fn a_store_keeps_the_clients_of_its_last_run() {
    // One more than any memory gives.
    const LAST: u64 = 100_001;
    for mode in ["durable", "log", "volatile"] {
        let dir = temp_dir(&format!("last-{mode}"));
        let db = dir.join("store.sqlite");
        let conf = dir.join("mosquitto.conf");
        let under = |line: &str| {
            std::fs::write(&conf, format!("allow_anonymous true\n{line}\n")).unwrap();
            let mut args = vec!["-c".to_owned(), conf.to_str().unwrap().to_owned()];
            args.extend(limited(&db, mode, "4M"));
            args
        };
        let run = |line: &str| {
            Broker::start(Command::new(env!("CARGO_BIN_EXE_mqttiumd")).args(under(line)))
        };
        let warned = || {
            let journal = std::fs::read_to_string(db.with_extension("jsonl")).unwrap();
            journal.contains(&format!(
                "global_max_clients {LAST} comes from the last run"
            ))
        };
        let broker = run(&format!("global_max_clients {LAST}"));
        for id in ["first", "second"] {
            assert!(!persistent(&broker, id).1);
        }
        broker.stop();
        assert!(!warned(), "{mode}");

        // A run that is killed leaves its number too.
        let broker = run("");
        assert_eq!(details(&db, "ready")["max_sessions"], LAST, "{mode}");
        assert!(warned(), "{mode}");
        broker.kill();
        let broker = run("");
        assert_eq!(details(&db, "ready")["max_sessions"], LAST, "{mode}");
        for id in ["first", "second"] {
            assert!(persistent(&broker, id).1, "{mode}: {id}");
        }
        broker.stop();

        let args = under("global_max_clients 1");
        let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(code, 78, "{mode}: {stderr}");
        let refused = details(&db, "startup_or_runtime_refused");
        assert_eq!(refused["code"], "store_over_limit", "{mode}");
        assert_eq!(refused["setting"], "global_max_clients", "{mode}");

        let broker = run("global_max_clients 2");
        assert_eq!(details(&db, "ready")["max_sessions"], 2, "{mode}");
        assert!(!warned(), "{mode}");
        assert!(persistent(&broker, "second").1, "{mode}");
        broker.stop();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A store whose clients could have 16,384 subscriptions each, the default
/// before 10,000: one that has 12,000 keeps them.
#[test]
fn a_client_keeps_more_subscriptions_than_the_default() {
    const FILTERS: usize = 12_000;
    let dir = temp_dir("subscriptions");
    let db = dir.join("store.sqlite");
    let conf = dir.join("mosquitto.conf");
    let run = |lines: &str| {
        std::fs::write(&conf, format!("allow_anonymous true\n{lines}")).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        command.arg("-c").arg(&conf);
        Broker::start(command.args(limited(&db, "durable", "64M")))
    };
    let broker = run("global_max_clients 4096\nmqttiumd_max_subscriptions_per_client 16384\n");
    let (mut client, _) = persistent(&broker, "many");
    let filters: Vec<String> = (0..FILTERS).map(|n| format!("filter/{n}")).collect();
    for part in filters.chunks(500) {
        let mut body = vec![0, 1];
        for filter in part {
            text(filter, &mut body);
            body.push(1);
        }
        client.write_all(&packet(0x82, &body)).unwrap();
        let (first, suback) = read_packet(&mut client).unwrap();
        assert_eq!(first, 0x90);
        assert!(suback[2..].iter().all(|code| *code == 1), "all granted");
    }
    drop(client);
    broker.stop();

    let broker = run("");
    let (mut client, present) = persistent(&broker, "many");
    assert!(present);
    let last = &filters[FILTERS - 1];
    let mut body = Vec::new();
    text(last, &mut body);
    body.extend([0, 7]);
    body.extend(b"kept");
    client.write_all(&packet(0x32, &body)).unwrap();
    let received = std::iter::from_fn(|| read_packet(&mut client).ok())
        .find(|(first, _)| first & 0xf0 == 0x30)
        .expect("its message");
    assert_eq!(received.1[2..2 + last.len()], *last.as_bytes());
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// What the messages in memory may take is recorded at each start: a third of
/// `mqttiumd_transit_messages_limit` for those that go out at QoS 0, a third for
/// those loaded from the store, and `mqttiumd_clean_session_messages_limit`.
#[test]
fn a_start_records_what_the_messages_in_memory_may_take() {
    let dir = temp_dir("transit");
    let db = dir.join("store.sqlite");
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        "allow_anonymous true\nmqttiumd_transit_messages_limit 1M\n\
         mqttiumd_clean_session_messages_limit 2M\n",
    )
    .unwrap();
    let mut args = vec!["-c".to_owned(), conf.to_str().unwrap().to_owned()];
    args.extend(limited(&db, "durable", "4M"));
    RetainedSession::start(&args).stop();
    let limit = details(&db, "transit_messages_limit");
    assert_eq!(limit["setting"], "1048576", "{limit}");
    assert_eq!(limit["transit_bytes"], "1048576", "{limit}");
    assert_eq!(limit["arriving_bytes"], "349525", "{limit}");
    assert_eq!(limit["shares"], 1, "{limit}");
    assert_eq!(limit["share_bytes"], "349525", "{limit}");
    let limit = details(&db, "clean_session_messages_limit");
    assert_eq!(limit["setting"], "2097152", "{limit}");
    assert_eq!(limit["limit_bytes"], "2097152", "{limit}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Places the system does not give refuse the start: the record names the
/// limit, how many places it has, their size and the setting to lower.
#[test]
#[cfg(target_os = "linux")]
fn places_that_cannot_be_reserved_are_named() {
    {
        let (messages, code) = ("100000000", "owner_creation");
        let dir = temp_dir("places");
        let db = dir.join("store.sqlite");
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!("allow_anonymous true\nmqttiumd_max_stored_messages {messages}\n"),
        )
        .unwrap();
        // 5 GiB of address space: the places of 10,000,000 messages take more
        // than half of it.
        let output = Command::new("sh")
            .args(["-c", "ulimit -v 5242880 && exec \"$0\" \"$@\""])
            .arg(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .args(limited(&db, "volatile", "64M"))
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        let refused = details(&db, "startup_or_runtime_refused");
        assert_eq!(refused["code"], code, "{refused}");
        assert_eq!(refused["limit"], "max_deliveries", "{refused}");
        // The reads under way have a few more.
        let messages: u64 = messages.parse().unwrap();
        let places: u64 = refused["places"].as_str().unwrap().parse().unwrap();
        assert!((messages..messages + 8_192).contains(&places), "{refused}");
        assert_eq!(
            refused["setting"], "mqttiumd_max_stored_messages",
            "{refused}"
        );
        let bytes: u64 = refused["bytes"].as_str().unwrap().parse().unwrap();
        assert!(bytes / messages > 270, "the size of the places: {refused}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A `durable` store may hold more than the memory of the machine: the start
/// needs what its rows take, not its payloads. An empty store starts in 64 MiB
/// of data.
#[test]
#[cfg(target_os = "linux")]
fn a_durable_store_larger_than_the_memory_starts() {
    let dir = temp_dir("larger");
    let db = dir.join("store.sqlite");
    // The tables of the broker reserve room for as many messages, not memory;
    // the limit below counts both.
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        "allow_anonymous true\nglobal_max_clients 4096\nmqttiumd_max_stored_messages 65536\n",
    )
    .unwrap();
    let mut args = vec!["-c".to_owned(), conf.to_str().unwrap().to_owned()];
    args.extend(limited(&db, "durable", "256M"));
    let mut broker = RetainedSession::start(&args);
    for topic in b'0'..b'0' + 64 {
        broker.retain(topic, 1_000_000);
    }
    broker.stop();
    let script = "ulimit -d 98304 && exec \"$0\" \"$@\"";
    RetainedSession::run(
        Command::new("sh")
            .args(["-c", script, env!("CARGO_BIN_EXE_mqttiumd")])
            .args(args),
    )
    .stop();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A store of another format is refused by the name of its format, beside
/// those this build reads, in every mode, and left as it was.
#[test]
fn a_store_of_another_format_is_refused_by_its_name() {
    let dir = temp_dir("format");
    let db = dir.join("store.sqlite");
    RetainedSession::start(&limited(&db, "durable", "4M")).stop();
    // `PRAGMA user_version`: four bytes at 60 in the header of the file.
    let mut file = std::fs::read(&db).unwrap();
    file[60..64].copy_from_slice(&18_u32.to_be_bytes());
    std::fs::write(&db, &file).unwrap();
    for mode in ["durable", "log", "volatile"] {
        let args = limited(&db, mode, "4M");
        let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
        assert_eq!(code, 78, "{mode}: {stderr}");
        assert_eq!(
            details(&db, "startup_or_runtime_refused"),
            serde_json::json!({
                "code": "store_format_unsupported",
                "format": "schema 18",
                "reads": "schema 28 or 29",
            }),
            "{mode}"
        );
        assert_eq!(std::fs::read(&db).unwrap(), file, "{mode}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The share a percentage gives is written in the journal at each start; it
/// refuses the start where the system does not tell its memory.
#[test]
fn a_start_records_what_the_stored_messages_may_take() {
    for (mode, of) in [("durable", "file system"), ("log", "memory of the ")] {
        let dir = temp_dir(&format!("share-{mode}"));
        let db = dir.join("store.sqlite");
        let args = limited(&db, mode, "10%");
        if mode == "log" && !cfg!(target_os = "linux") {
            let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
            assert_eq!(code, 2, "{stderr}");
            assert!(
                stderr.contains("stored_messages_limit_unmeasured"),
                "{stderr}"
            );
            continue;
        }
        RetainedSession::start(&args).stop();
        let share = details(&db, "stored_messages_limit");
        assert_eq!(share["setting"], "10%", "{share}");
        assert!(share["of"].as_str().unwrap().starts_with(of), "{share}");
        let bytes = |name: &str| share[name].as_str().unwrap().parse::<u64>().unwrap();
        let limit = bytes("limit_bytes");
        assert_eq!(limit, bytes("total_bytes") / 10, "{share}");
        assert_eq!(bytes("stored_bytes"), limit - limit / 9, "{share}");
        assert_eq!(bytes("retained_bytes"), bytes("stored_bytes") / 2);
        // In `durable` the memory bounds them too, where the disk is large.
        let (wills, most) = (bytes("will_bytes"), bytes("stored_bytes") / 8);
        assert!(
            wills == most || mode == "durable" && wills < most,
            "{share}"
        );
        assert_eq!(
            bytes("message_bytes"),
            bytes("stored_bytes") - bytes("will_bytes")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Two deliveries of one session under one packet identifier: a PUBACK would
/// name either. The stored table refuses them, and the start does not count
/// on it: it refuses a store whose table has lost that rule.
#[test]
fn a_session_with_two_deliveries_under_one_identifier_refuses_the_start() {
    for mode in ["durable", "log", "volatile"] {
        for same in [false, true] {
            let dir = temp_dir(&format!("identifier-{mode}-{same}"));
            let db = dir.join("store.sqlite");
            let args = limited(&db, mode, "4M");
            let mut broker = RetainedSession::start(&args);
            let mut subscriber = TcpStream::connect(broker.client.peer_addr().unwrap()).unwrap();
            (subscriber.set_read_timeout(Some(Duration::from_secs(20)))).unwrap();
            subscriber
                .write_all(b"\x10\x0d\0\x04MQTT\x04\0\0\0\0\x01s")
                .unwrap();
            let mut connack = [0; 4];
            subscriber.read_exact(&mut connack).unwrap();
            assert_eq!(connack, [0x20, 2, 0, 0]);
            subscriber
                .write_all(&[0x82, 6, 0, 1, 0, 1, b't', 1])
                .unwrap();
            let mut suback = [0; 5];
            subscriber.read_exact(&mut suback).unwrap();
            assert_eq!(suback, [0x90, 3, 0, 1, 1]);
            for identifier in [1, 2] {
                broker
                    .client
                    .write_all(&[0x32, 6, 0, 1, b't', 0, identifier, b'm'])
                    .unwrap();
                let mut publish = [0; 8];
                subscriber.read_exact(&mut publish).unwrap();
                assert_eq!(publish, [0x32, 6, 0, 1, b't', 0, identifier, b'm']);
                let mut puback = [0; 4];
                broker.client.read_exact(&mut puback).unwrap();
                assert_eq!(puback, [0x40, 2, 0, identifier]);
            }
            broker.stop();

            let stored = rusqlite::Connection::open(&db).unwrap();
            let one = "UPDATE outbound SET packet_id = 1";
            let refused = stored.execute(one, []).unwrap_err().to_string();
            assert!(refused.contains("UNIQUE"), "{mode}: {refused}");
            stored
                .execute_batch(
                    "BEGIN;
                     CREATE TABLE altered (
                         publication BLOB NOT NULL,
                         idx INTEGER NOT NULL,
                         target BLOB NOT NULL,
                         target_revision BLOB NOT NULL,
                         packet_id INTEGER NOT NULL,
                         claim BLOB NOT NULL,
                         PRIMARY KEY (publication, idx)
                     ) STRICT, WITHOUT ROWID;
                     INSERT INTO altered SELECT publication, idx, target, target_revision,
                                                packet_id, claim FROM outbound;
                     DROP TABLE outbound;
                     ALTER TABLE altered RENAME TO outbound;
                     COMMIT",
                )
                .unwrap();
            if same {
                assert_eq!(stored.execute(one, []).unwrap(), 2, "{mode}");
            }
            stored.close().unwrap();

            if same {
                let (code, stderr) = start(&args.iter().map(String::as_str).collect::<Vec<_>>());
                assert_eq!(code, 2, "{mode}: {stderr}");
                let refused = details(&db, "startup_or_runtime_refused");
                assert_eq!(refused["code"], "core_fault", "{mode}: {refused}");
            } else {
                RetainedSession::start(&args).stop();
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// The broker finds a damaged page when it starts, or while it serves. What it
/// prints is all that its operator has: the file, what was found, what to do
/// and what it costs. Nothing of a message nor of a client is in it.
#[test]
fn a_damaged_store_says_which_file_and_what_to_do() {
    for (serving, damaged) in [(false, "sessions"), (true, "payloads")] {
        let dir = temp_dir(damaged);
        let db = dir.join("store.sqlite");
        let args = limited(&db, "durable", "16M");
        let mut broker = RetainedSession::start(&args);
        // A session that is away, and messages kept for it: more than SQLite
        // keeps in memory (2 MB), so its first one is read from the file.
        let address = broker.client.peer_addr().unwrap();
        let connect = b"\x10\x14\0\x04MQTT\x04\0\0\0\0\x08kitchen1";
        let mut away = TcpStream::connect(address).unwrap();
        (away.set_read_timeout(Some(Duration::from_secs(20)))).unwrap();
        away.write_all(connect).unwrap();
        away.read_exact(&mut [0; 4]).unwrap();
        away.write_all(&[0x82, 6, 0, 1, 0, 1, b't', 1]).unwrap();
        away.read_exact(&mut [0; 5]).unwrap();
        away.write_all(&[0xe0, 0]).unwrap();
        assert_eq!(away.read(&mut [0; 1]).unwrap(), 0);
        // 64,005 bytes follow the length.
        let mut publish = b"\x32\x85\xf4\x03\0\x01t\0\x01".to_vec();
        publish.extend(b"doorbell".repeat(8_000));
        for _ in 0..60 {
            broker.client.write_all(&publish).unwrap();
            broker.client.read_exact(&mut [0; 4]).unwrap();
        }
        broker.stop();

        let pages: Vec<(u64, u64)> = {
            let stored = rusqlite::Connection::open(&db).unwrap();
            let places = "SELECT pgoffset, pageno FROM dbstat WHERE name = ?1";
            let mut places = stored.prepare(places).unwrap();
            let places = places.query_map([damaged], |row| {
                Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64))
            });
            places.unwrap().map(Result::unwrap).collect()
        };
        let damage = || {
            use std::os::unix::fs::FileExt;
            let file = std::fs::OpenOptions::new().write(true).open(&db).unwrap();
            for (place, _) in &pages {
                // No page of a tree has this type.
                file.write_all_at(&[0xff], *place).unwrap();
            }
        };
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqttiumd"));
        command.args(&args).stderr(Stdio::piped());
        let said = if serving {
            let mut broker = RetainedSession::run(&mut command);
            damage();
            let mut back = TcpStream::connect(broker.client.peer_addr().unwrap()).unwrap();
            back.write_all(connect).unwrap();
            let late = std::time::Instant::now() + Duration::from_secs(20);
            let ended = loop {
                if let Some(ended) = broker.broker.child.try_wait().unwrap() {
                    break ended;
                }
                assert!(std::time::Instant::now() < late, "it still serves");
                std::thread::sleep(Duration::from_millis(20));
            };
            let mut said = String::new();
            let mut stderr = broker.broker.child.stderr.take().unwrap();
            stderr.read_to_string(&mut said).unwrap();
            assert_eq!(ended.code(), Some(2), "{said}");
            said
        } else {
            damage();
            let Output { status, stderr, .. } = command.output().unwrap();
            assert_eq!(status.code(), Some(2));
            String::from_utf8(stderr).unwrap()
        };
        let what_to_do = &said[said.find("is damaged").unwrap_or_else(|| panic!("{said}"))..];
        for word in [
            "Stop",
            "Move",
            "keep",
            "backup",
            "empty",
            "lost",
            "subscribe",
        ] {
            assert!(what_to_do.contains(word), "{word}: {said}");
        }
        assert!(said.contains(db.to_str().unwrap()), "{said}");
        let refused = details(&db, "startup_or_runtime_refused");
        assert_eq!(refused["code"], "durable_read", "{refused}");
        if !serving {
            let page = format!("page {}", pages[0].1);
            assert!(refused["found"].as_str().unwrap().contains(&page), "{said}");
            assert!(what_to_do.contains(&page), "{said}");
        }
        for word in ["kitchen", "doorbell"] {
            assert!(!said.contains(word), "{word}: {said}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The system refuses a write of the store, as a full or a failing disk does:
/// the file may be whole, and the steps for a damaged one would lose it.
#[test]
fn a_disk_that_returns_an_error_is_not_a_damaged_store() {
    let dir = temp_dir("disk");
    let db = dir.join("store.sqlite");
    RetainedSession::start(&limited(&db, "durable", "4M")).stop();
    // No file of the broker grows past 16 KiB, and SQLite needs one of 32 beside
    // the store. The signal of such a refusal is ignored: a disk sends none.
    let limit = "trap '' XFSZ; exec prlimit --fsize=16384 \"$0\" \"$@\"";
    let Output { status, stderr, .. } = Command::new("sh")
        .args(["-c", limit, env!("CARGO_BIN_EXE_mqttiumd")])
        .args(limited(&db, "durable", "4M"))
        .output()
        .unwrap();
    let said = String::from_utf8(stderr).unwrap();
    assert_eq!(status.code(), Some(2), "{said}");
    assert!(said.contains("\"cause\":\"Io\""), "{said}");
    let store = db.to_str().unwrap();
    for word in [
        "disk returned an error",
        "may be whole",
        "do not replace",
        "free space",
        store,
    ] {
        assert!(said.contains(word), "{word}: {said}");
    }
    assert!(!said.contains("is damaged"), "{said}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A certificate or a key that no other start could use exits with 78: a
/// service manager has nothing to try. One that is not there yet, or an
/// address in use, exits with 2.
#[test]
fn only_a_refusal_that_a_correction_lifts_exits_with_78() {
    let dir = temp_dir("permanent");
    let authority = crate::certificates::Authority::new(&dir);
    authority.pair("one");
    authority.pair("other");
    std::fs::write(dir.join("empty"), "").unwrap();
    let conf = dir.join("tls.conf");
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();
    let file = |name: &str| dir.join(name).display().to_string();
    let pair = |cert: &str, key: &str| {
        format!(
            "listener 0 127.0.0.1\ncertfile {}\nkeyfile {}\n",
            file(cert),
            file(key)
        )
    };
    for (listener, status, why) in [
        (
            pair("one.crt", "other.key"),
            78,
            "server_certificate_key_mismatch",
        ),
        (pair("one.crt", "empty"), 78, "invalid_private_key"),
        (pair("one.key", "one.key"), 78, "invalid_certificate_file"),
        (
            pair("missing.crt", "one.key"),
            2,
            "security_file_unavailable",
        ),
        (
            format!("listener {port} 127.0.0.1\n"),
            2,
            "listen_unavailable",
        ),
    ] {
        std::fs::write(&conf, format!("{listener}allow_anonymous true\n")).unwrap();
        let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
        assert!(stderr.contains(why), "{why}: {stderr}");
        assert_eq!(code, status, "{why}: {stderr}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A folder that is missing, or that the account may not write in, for the
/// store or for the journal: the start names the file and the error of the
/// system. It exits with 2: a disk may be mounted there later.
#[test]
fn a_folder_that_cannot_be_written_is_named() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("folder");
    let (missing, closed) = (dir.join("missing"), dir.join("closed"));
    std::fs::create_dir(&closed).unwrap();
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o500)).unwrap();
    let conf = dir.join("folder.conf");
    for (folder, error) in [(&missing, "No such file"), (&closed, "Permission denied")] {
        if folder == &closed && nix::unistd::geteuid().is_root() {
            continue;
        }
        let store = format!(
            "persistence true\npersistence_location {}/\nlog_dest stderr\n",
            folder.display()
        );
        let journal = folder.join("events.jsonl");
        let log = format!("log_dest file {}\n", journal.display());
        for (lines, file) in [(store, folder.join("mqttiumd.sqlite")), (log, journal)] {
            std::fs::write(
                &conf,
                format!("listener 0 127.0.0.1\nallow_anonymous true\n{lines}"),
            )
            .unwrap();
            let (code, stderr) = start(&["-c", conf.to_str().unwrap()]);
            assert_eq!(code, 2, "{stderr}");
            assert!(stderr.contains(file.to_str().unwrap()), "{stderr}");
            assert!(stderr.contains(error), "{stderr}");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
