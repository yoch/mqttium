//! A Will that waits for its delay (MQTT 5 §3.1.3.2.2) and the properties of its
//! message, from the program and in each storage mode: when it is published, who
//! takes it back, and what its readers get.
//!
//! Native witnesses of the conformance gate: a message `conformance-guard:
//! <name>` names what must hold before a claim is graded, `conformance-assert:
//! <name>` the claim's own observation. No absence is inferred from a silent
//! read: a reader that must not get a Will gets the message published behind it
//! first.
#![cfg(target_os = "linux")]

#[path = "support/journal.rs"]
mod journal;
#[path = "wire/support.rs"]
#[allow(dead_code)]
mod support;

use support::{Broker, Client, broker_command, packet, read_varint, text};

use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const HOUR: u32 = 3_600;
const MODES: [&str; 3] = ["durable", "log", "volatile"];

fn directory(name: &str, mode: &str) -> PathBuf {
    let name = format!("mqttiumd-will-{name}-{mode}-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The broker on the store of `dir`, for the `run`th time.
fn broker(dir: &Path, mode: &str, run: usize) -> Broker {
    let events = dir.join(format!("events-{run}.jsonl"));
    let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
    command
        .arg(if run == 0 { "--db" } else { "--existing-db" })
        .arg(dir.join("store.sqlite"))
        .args(["--listen", "127.0.0.1:0", "--storage-mode", mode])
        .args(match mode {
            "volatile" => &["--snapshot-interval", "3600"][..],
            _ => &[],
        })
        .arg("--events")
        .arg(&events);
    Broker::start(&mut command)
        .in_dir(dir.to_owned(), false)
        .with_events(events)
}

/// What a client asks for with its CONNECT.
#[derive(Clone, Copy)]
struct Asks {
    clean_start: bool,
    /// Its Session Expiry Interval.
    expiry: u32,
    /// The Will Delay Interval of its Will `offline`, retained on `state`.
    delay: Option<u32>,
}

/// The properties of the message of the Will, as they are written.
fn of_message() -> Vec<u8> {
    // Payload Format Indicator, Message Expiry Interval.
    let mut properties = vec![0x01, 1, 0x02, 0, 0, 0, 100];
    for (id, value) in [(0x03, "text"), (0x08, "answers"), (0x09, "7")] {
        properties.push(id);
        text(value, &mut properties);
    }
    for (name, value) in [("b", "1"), ("a", "2"), ("b", "1"), ("c", "3")] {
        properties.push(0x26);
        text(name, &mut properties);
        text(value, &mut properties);
    }
    properties
}

/// The connection of `id`, and whether its session was there.
fn connect(broker: &Broker, id: &str, asks: Asks) -> (Client, bool) {
    let stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut client = Client {
        stream,
        level: 5,
        session_present: false,
    };
    let mut body = Vec::new();
    text("MQTT", &mut body);
    let will = if asks.delay.is_some() { 0x2c } else { 0 };
    body.extend([5, will | u8::from(asks.clean_start) << 1, 0, 60, 5, 0x11]);
    body.extend(asks.expiry.to_be_bytes());
    text(id, &mut body);
    if let Some(delay) = asks.delay {
        let mut properties = of_message();
        properties.push(0x18);
        properties.extend(delay.to_be_bytes());
        body.push(u8::try_from(properties.len()).unwrap());
        body.extend(properties);
        text("state", &mut body);
        text("offline", &mut body);
    }
    client.send(&packet(0x10, &body));
    let (first, connack) = client.read();
    assert_eq!((first, connack[1]), (0x20, 0), "{connack:02x?}");
    let present = connack[0] == 1;
    (client, present)
}

const fn leaves(delay: u32, expiry: u32) -> Asks {
    Asks {
        clean_start: false,
        expiry,
        delay: Some(delay),
    }
}

const RESUMES: Asks = Asks {
    clean_start: false,
    expiry: HOUR,
    delay: None,
};

/// A reader of `state`.
fn reader(broker: &Broker) -> Client {
    let mut reader = Client::connect(broker.addr, 5, "reader");
    reader.subscribe(1, "state");
    reader
}

/// Publishes `payload` to retain on `state` at QoS 1, and has it taken.
fn says(client: &mut Client, payload: &str) {
    let mut body = Vec::new();
    text("state", &mut body);
    body.extend([0, 9, 0]);
    body.extend(payload.as_bytes());
    client.send(&packet(0x33, &body));
    assert_eq!(client.read().0, 0x40, "taken");
}

/// The payload of the next message, acknowledged, and its properties.
fn reads(reader: &mut Client) -> (String, Vec<u8>) {
    let (first, body) = reader.read();
    assert_eq!(first & 0xf6, 0x32, "a message at QoS 1: {first:02x}");
    let at = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
    let (length, size) = read_varint(&body[at + 2..]);
    let properties = at + 2 + size;
    reader.send(&packet(0x40, &body[at..at + 2]));
    let payload = String::from_utf8(body[properties + length..].to_vec()).unwrap();
    (payload, body[properties..properties + length].to_vec())
}

/// It goes when its delay has passed, or when the session ends if that comes
/// first, with the properties that its client gave: those of its message, and
/// not its delay. Its lifetime begins then (MQTT-3.1.3-10).
#[test]
fn a_will_goes_when_it_is_due_with_its_properties() {
    for mode in MODES {
        let dir = directory("due", mode);
        let broker = broker(&dir, mode, 0);
        for (delay, expiry, wait) in [(1, HOUR, 1), (60, 1, 1), (60, 0, 0), (0, HOUR, 0)] {
            let mut reader = reader(&broker);
            let id = format!("source-{delay}-{expiry}");
            let (source, _) = connect(&broker, &id, leaves(delay, expiry));
            let mut other = Client::connect(broker.addr, 5, "other");
            let lost = Instant::now();
            drop(source);
            if wait > 0 {
                std::thread::sleep(Duration::from_millis(200));
                says(&mut other, "before");
                assert_eq!(reads(&mut reader).0, "before");
            }
            // One more message is there within 5 s of its time.
            let patience = Duration::from_secs(wait + 5).saturating_sub(lost.elapsed());
            reader.stream.set_read_timeout(Some(patience)).unwrap();
            assert!(
                reader.stream.peek(&mut [0]).is_ok_and(|bytes| bytes > 0),
                "conformance-assert: will-published-when-due ({mode} {delay} {expiry})"
            );
            let (payload, mut properties) = reads(&mut reader);
            let after = lost.elapsed();
            assert_eq!(payload, "offline", "{mode} {delay} {expiry}");
            assert!(after >= Duration::from_secs(wait), "{mode}: {after:?}");
            let lifetime = properties.iter().position(|byte| *byte == 0x02).unwrap();
            let left = &mut properties[lifetime + 1..lifetime + 5];
            assert!((95..=100).contains(&left[3]), "{left:?}");
            left[3] = 100;
            let user = |properties: &[u8]| {
                let user = |(id, _): &(u8, Vec<u8>)| *id == 0x26;
                sorted(properties)
                    .into_iter()
                    .filter(user)
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                user(&properties),
                user(&of_message()),
                "conformance-assert: will-user-properties-in-order"
            );
            // In any order between them: only User Properties have one.
            assert_eq!(sorted(&properties), sorted(&of_message()));
            says(&mut other, "");
            assert_eq!(reads(&mut reader).0, "");
        }
    }
}

/// The properties of a message, by their identifiers, those of one identifier in
/// their order.
fn sorted(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut all = Vec::new();
    while let Some((&id, rest)) = bytes.split_first() {
        let field = |at: usize| 2 + usize::from(u16::from_be_bytes([rest[at], rest[at + 1]]));
        let length = match id {
            0x01 => 1,
            0x02 => 4,
            0x03 | 0x08 | 0x09 => field(0),
            0x26 => field(0) + field(field(0)),
            _ => panic!("not a property of its message: {id:02x}"),
        };
        all.push((id, rest[..length].to_vec()));
        bytes = &rest[length..];
    }
    all.sort_by_key(|(id, _)| *id);
    all
}

/// Its client comes back to its session in time: the Will is not sent
/// (MQTT-3.1.3-9), then nor when its delay has passed.
#[test]
fn a_client_back_in_time_takes_its_will_back() {
    for mode in MODES {
        let dir = directory("back", mode);
        let broker = broker(&dir, mode, 0);
        let mut reader = reader(&broker);
        let (source, _) = connect(&broker, "source", leaves(2, HOUR));
        let lost = Instant::now();
        drop(source);
        std::thread::sleep(Duration::from_millis(300));
        let in_time = lost.elapsed() < Duration::from_millis(1_500);
        assert!(in_time, "conformance-guard: in time ({mode})");
        let (mut back, present) = connect(&broker, "source", RESUMES);
        assert!(present, "conformance-guard: resumed ({mode})");
        std::thread::sleep(Duration::from_millis(2_500));
        says(&mut back, "online");
        assert_eq!(
            reads(&mut reader).0,
            "online",
            "conformance-assert: will-withheld ({mode})"
        );
        // It has no Will any more.
        drop(back);
        let (mut back, _) = connect(&broker, "source", RESUMES);
        says(&mut back, "again");
        assert_eq!(reads(&mut reader).0, "again", "{mode}");
    }
}

/// Its client asks for a new session: the one it leaves ends, and its Will goes
/// at once, before anything that the client says next.
#[test]
fn a_new_session_sends_the_will_of_the_last_one_first() {
    for mode in MODES {
        for taken_over in [false, true] {
            let dir = directory("clean", mode);
            let broker = broker(&dir, mode, 0);
            let mut reader = reader(&broker);
            let (source, _) = connect(&broker, "source", leaves(600, HOUR));
            let source = taken_over.then_some(source);
            let asked = Instant::now();
            let asks = Asks {
                clean_start: true,
                ..RESUMES
            };
            let (mut new, present) = connect(&broker, "source", asks);
            assert!(!present, "{mode}");
            assert!(asked.elapsed() < Duration::from_secs(10), "{mode}");
            drop(source);
            says(&mut new, "online");
            assert_eq!(reads(&mut reader).0, "offline", "{mode} {taken_over}");
            assert_eq!(reads(&mut reader).0, "online", "{mode} {taken_over}");
        }
    }
}

/// The broker stops while a Will waits, and another client is connected: the time
/// of the stop counts for the first, and the second is lost when it starts.
#[test]
fn a_will_that_waits_goes_after_a_restart() {
    for mode in MODES {
        let dir = directory("restart", mode);
        let mut first = broker(&dir, mode, 0);
        first.keep_dir = true;
        let mut reader_session = connect(&first, "reader", RESUMES).0;
        reader_session.subscribe(1, "state");
        let (source, _) = connect(&first, "source", leaves(2, HOUR));
        drop(source);
        std::thread::sleep(Duration::from_millis(300));
        let lost = Instant::now();
        first.stop();
        let second = broker(&dir, mode, 1);
        let (mut reader, present) = connect(&second, "reader", RESUMES);
        assert!(present, "{mode}");
        let (payload, _) = reads(&mut reader);
        assert_eq!(payload, "offline", "{mode}");
        let after = lost.elapsed();
        assert!(after >= Duration::from_millis(1_600), "{mode}: {after:?}");
        assert!(after < Duration::from_secs(10), "{mode}: {after:?}");
    }
}
