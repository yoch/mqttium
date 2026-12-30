//! The identifier that the broker assigns to a client that gives none, from a
//! configuration file: it is unique, the CONNACK of MQTT 5 names it, and the
//! CONNECT is served as if the client had given it.
//!
//! A real executable over loopback TCP. Native witnesses of the conformance
//! gate: a message `conformance-guard: <name>` names what must hold before a
//! claim is graded, `conformance-assert: <name>` the claim's own observation.
#![cfg(target_os = "linux")]

#[path = "support/journal.rs"]
mod journal;
#[path = "wire/support.rs"]
#[allow(dead_code)]
mod support;

use support::{Broker, bytes_field, packet, read_packet, read_varint};

use std::io::{ErrorKind, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const V5: u8 = 5;
const V311: u8 = 4;

fn start(name: &str) -> Broker {
    let name = format!("mqttiumd-assigned-id-{name}-{}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("mosquitto.conf");
    let events = dir.join("events.jsonl");
    std::fs::write(
        &conf,
        format!(
            "persistence false\nmqttiumd_events {}\nlistener 0 127.0.0.1\nallow_anonymous true\n",
            events.display()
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

/// A connection of `client_id`, and its CONNACK. The session of an MQTT 5
/// client is kept 300 s after it.
fn connect(broker: &Broker, level: u8, client_id: &[u8], clean: bool) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[level, if clean { 0x02 } else { 0 }, 0, 60]);
    if level == V5 {
        body.extend_from_slice(&[5, 0x11, 0, 0, 0x01, 0x2c]);
    }
    bytes_field(client_id, &mut body);
    stream.write_all(&packet(0x10, &body)).unwrap();
    let (first, connack) = read_packet(&mut stream).expect("conformance-guard: connack");
    assert!(
        first == 0x20 && connack[1] == 0,
        "conformance-guard: served ({first:02x} {connack:02x?})"
    );
    (stream, connack)
}

/// The Assigned Client Identifier (property 0x12) of an MQTT 5 CONNACK.
fn assigned(connack: &[u8]) -> Option<Vec<u8>> {
    let (length, used) = read_varint(&connack[2..]);
    let mut at = 2 + used;
    let end = at + length;
    while at < end {
        let id = connack[at];
        at += 1;
        let size = match id {
            0x13 | 0x21 | 0x22 => 2,
            0x11 | 0x27 => 4,
            0x12 => 2 + usize::from(u16::from_be_bytes([connack[at], connack[at + 1]])),
            0x24 | 0x25 | 0x28 | 0x29 | 0x2a => 1,
            _ => panic!("conformance-guard: known-property ({id:#04x})"),
        };
        if id == 0x12 {
            return Some(connack[at + 2..at + size].to_vec());
        }
        at += size;
    }
    None
}

/// Whether the broker still serves `client`: a PINGRESP, or its close.
fn served(client: &mut TcpStream) -> bool {
    let _ = client.write_all(&[0xc0, 0]);
    matches!(read_packet(client), Ok((0xd0, _)))
}

/// Whether the broker ended the connection of `client`, which sends nothing.
fn ended(client: &mut TcpStream) -> bool {
    match read_packet(client) {
        Ok(_) => false,
        Err(error) => !matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
    }
}

/// The topic and the payload of an MQTT 5 PUBLISH at QoS 1 without
/// properties.
fn message(body: &[u8]) -> (&[u8], &[u8]) {
    let end = 2 + usize::from(u16::from_be_bytes([body[0], body[1]]));
    assert_eq!(body[end + 2], 0, "conformance-guard: no-properties");
    (&body[2..end], &body[end + 3..])
}

fn subscribe(client: &mut TcpStream, level: u8, filter: &[u8]) {
    let mut body = vec![0, 1];
    if level == V5 {
        body.push(0);
    }
    bytes_field(filter, &mut body);
    body.push(1);
    client.write_all(&packet(0x82, &body)).unwrap();
    let (first, suback) = read_packet(client).expect("conformance-guard: suback");
    assert!(
        first == 0x90 && suback.last() == Some(&1),
        "conformance-guard: subscribed ({first:02x} {suback:02x?})"
    );
}

/// Four clients without an identifier, all connected, Clean Start 1 and 0:
/// four identifiers, and none of them takes the connection of another.
#[test]
fn clients_without_an_identifier_get_one_each() {
    let broker = start("unique");
    let mut clients = [true, false, true, false].map(|clean| connect(&broker, V5, b"", clean));
    let ids = clients.each_ref().map(|(_, connack)| assigned(connack));
    let alone = |id: &Option<Vec<u8>>| {
        id.as_ref().is_some_and(|id| !id.is_empty())
            && ids.iter().filter(|other| *other == id).count() == 1
    };
    let served = clients.each_mut().map(|(client, _)| served(client));
    assert!(
        ids.iter().all(alone) && served == [true; 4],
        "conformance-assert: assigned-ids-unique ({ids:?}, still served {served:?})"
    );
}

/// The CONNACK of a client without an identifier names the one assigned,
/// Clean Start 1 and 0.
#[test]
fn the_connack_names_the_assigned_identifier() {
    let broker = start("announced");
    for clean in [true, false] {
        let (_client, connack) = connect(&broker, V5, b"", clean);
        let id = assigned(&connack);
        assert!(
            id.as_ref().is_some_and(|id| !id.is_empty()),
            "conformance-assert: assigned-id-in-connack (Clean Start {clean}: {connack:02x?})"
        );
    }
}

/// The session of a client without an identifier is that of the identifier
/// its CONNACK names: a client that gives it finds the session, with its
/// subscription and the message that came meanwhile. Each session has a topic
/// and a payload of its own, so that one is not taken for the other.
#[test]
fn the_assigned_identifier_names_the_session() {
    let broker = start("session");
    for (clean, topic) in [(true, &b"clean/1"[..]), (false, b"clean/0")] {
        let (mut client, connack) = connect(&broker, V5, b"", clean);
        let id = assigned(&connack);
        subscribe(&mut client, V5, topic);
        client.write_all(&[0xe0, 0]).unwrap();
        assert!(
            read_packet(&mut client).is_err(),
            "conformance-guard: disconnected"
        );
        let (mut publisher, _) = connect(&broker, V5, b"publisher", true);
        let mut body = Vec::new();
        bytes_field(topic, &mut body);
        body.extend_from_slice(&[0, 1, 0]);
        body.extend_from_slice(&[b"meanwhile ", topic].concat());
        publisher.write_all(&packet(0x32, &body)).unwrap();
        let puback = read_packet(&mut publisher).expect("conformance-guard: puback");
        assert_eq!(puback.0, 0x40, "conformance-guard: puback");
        let again = id.as_ref().map(|id| {
            let (mut client, connack) = connect(&broker, V5, id, false);
            // A session found has the message; none is read of another.
            let message = (connack[0] == 1).then(|| read_packet(&mut client));
            (connack[0], message)
        });
        let found = matches!(&again, Some((1, Some(Ok((0x32, body)))))
            if message(body) == (topic, &[b"meanwhile ", topic].concat()[..]));
        assert!(
            found,
            "conformance-assert: assigned-id-names-the-session (Clean Start {clean}, {id:?}: {again:02x?})"
        );
    }
}

/// The identifiers of the MQTT 3.1.1 CONNECTs served, in order, once there
/// are `count`: MQTT 3.1.1 has no means to tell a client its own.
fn journalled(broker: &Broker, count: usize) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ids: Vec<_> = broker
            .events("connect_validated")
            .iter()
            .map(|event| {
                event["details"]["client"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect();
        if ids.len() >= count {
            return ids;
        }
        assert!(
            Instant::now() < deadline,
            "conformance-guard: journalled ({ids:?})"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Three MQTT 3.1.1 clients without an identifier, all connected: were two
/// the same client, the later would have ended the connection of the other
/// (MQTT-3.1.4-2).
#[test]
fn legacy_clients_without_an_identifier_get_one_each() {
    let broker = start("legacy-unique");
    let mut clients = [(); 3].map(|()| connect(&broker, V311, b"", true).0);
    let served = clients.each_mut().map(served);
    let mut ids = journalled(&broker, 3);
    ids.sort_unstable();
    ids.dedup();
    assert!(
        served == [true; 3] && ids.len() == 3 && !ids.contains(&String::new()),
        "conformance-assert: legacy-assigned-ids-unique (still served {served:?}, {ids:?})"
    );
}

/// Each of two MQTT 3.1.1 clients without an identifier is the client of the
/// one assigned to it: for a client that gives that identifier the broker ends
/// its connection (MQTT-3.1.4-2), which sends nothing, and not that of the other.
#[test]
fn a_legacy_assigned_identifier_names_its_client() {
    let broker = start("legacy-client");
    let mut clients = [(); 2].map(|()| connect(&broker, V311, b"", true).0);
    let ids = journalled(&broker, 2);
    assert!(
        clients.iter_mut().all(served),
        "conformance-guard: both-served"
    );
    let _first = connect(&broker, V311, ids[0].as_bytes(), true);
    let first_ended = ended(&mut clients[0]);
    let second_served = served(&mut clients[1]);
    let _second = connect(&broker, V311, ids[1].as_bytes(), true);
    let second_ended = ended(&mut clients[1]);
    assert!(
        first_ended && second_served && second_ended,
        "conformance-assert: legacy-assigned-id-names-the-client ({ids:?}: the first ended when its own is given {first_ended}, the second served then {second_served}, ended when its own is given {second_ended})"
    );
}
