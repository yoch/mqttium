//! A PUBLISH that the broker cannot process for now (MQTT 3.1.1 §4.8): its
//! store has no room, and has some again once messages were delivered. MQTT
//! 3.1.1 has no packet to say so: the connection it came on is closed.
//!
//! A real executable over loopback TCP. Native witness of the conformance
//! gate: a message `conformance-guard: <name>` names what must hold before the
//! claim is graded, `conformance-assert: <name>` the claim's own observation.
#![cfg(target_os = "linux")]

#[path = "support/journal.rs"]
mod journal;
#[path = "wire/support.rs"]
#[allow(dead_code)]
mod support;

use support::{Broker, Client, bytes_field, packet, read_packet};

use std::io::{ErrorKind, Read};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const V311: u8 = 4;
/// `mqttiumd_max_stored_messages`; an eighth of them is for the Wills.
const PLACES: u16 = 16;
const MESSAGES: u16 = PLACES / 8 * 7;

fn start() -> Broker {
    let name = format!("mqttiumd-transient-error-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        format!(
            "persistence false\nmqttiumd_events {}\nmqttiumd_max_stored_messages {PLACES}\nlistener 0 127.0.0.1\nallow_anonymous true\n",
            dir.join("events.jsonl").display()
        ),
    )
    .unwrap();
    Broker::start(
        Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
            .stderr(Stdio::inherit()),
    )
    .in_dir(dir, false)
}

fn publish(qos: u8, id: u16) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"held", &mut body);
    body.extend_from_slice(&id.to_be_bytes());
    body.extend_from_slice(b"message");
    packet(0x30 | (qos << 1), &body)
}

/// What the broker does with `client` within 3 s, nothing more being sent:
/// `Some(true)` a close, `Some(false)` a byte, `None` neither.
fn closed(client: &mut Client) -> Option<bool> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut byte = [0u8; 1];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        client.stream.set_read_timeout(Some(left)).unwrap();
        match client.stream.read(&mut byte) {
            Ok(read) => return Some(read == 0),
            Err(error) => match error.kind() {
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted => return Some(true),
                ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut => {}
                other => panic!("conformance-guard: read ({other:?})"),
            },
        }
    }
}

#[test]
fn a_legacy_publish_the_store_has_no_room_for_closes_its_connection() {
    let broker = start();
    let wait = Duration::from_secs(5);
    let (mut away, _) = Client::persistent(broker.addr, V311, "away", None, 0, wait);
    away.subscribe(1, "held");
    away.send(&[0xe0, 0]);
    assert!(
        read_packet(&mut away.stream).is_err(),
        "conformance-guard: away"
    );
    let mut source = Client::connect(broker.addr, V311, "source");
    for id in 1..=MESSAGES {
        source.send(&publish(1, id));
        assert_eq!(
            source.read(),
            (0x40, id.to_be_bytes().to_vec()),
            "conformance-guard: stored"
        );
    }
    // The store is full: a PUBLISH at QoS 1, then at QoS 2.
    let ends = [1u8, 2].map(|qos| {
        let mut publisher = Client::connect(broker.addr, V311, &format!("refused-{qos}"));
        publisher.send(&publish(qos, 1));
        closed(&mut publisher)
    });
    assert!(
        ends == [Some(true); 2],
        "conformance-assert: transient-error-closes (QoS 1 and 2, closed: {ends:?})"
    );
    // The connections on which nothing went wrong are served.
    source.alive();
    // The error passes: once the messages were delivered, the same PUBLISH is
    // taken.
    let (mut away, present) = Client::persistent(broker.addr, V311, "away", None, 0, wait);
    assert!(present, "conformance-guard: session-kept");
    for _ in 0..MESSAGES {
        let (first, body) = away.read();
        assert_eq!(first, 0x32, "conformance-guard: delivered");
        away.send(&packet(0x40, &body[6..8]));
    }
    away.alive();
    for (qos, answer) in [(1u8, 0x40), (2, 0x50)] {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut publisher = Client::connect(broker.addr, V311, &format!("refused-{qos}"));
            publisher.send(&publish(qos, 1));
            if read_packet(&mut publisher.stream).is_ok_and(|(first, _)| first == answer) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "conformance-guard: transient (QoS {qos} still refused)"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}
