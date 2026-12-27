//! A PUBLISH its client may not make, read on the wire (record 0081): one on
//! a topic reserved for the broker (`$SYS`, `$share`), refused with or
//! without access rules, as Mosquitto 2.1.4 refuses it. Nothing is routed
//! and the connection stays. MQTT 5: QoS 1 gets PUBACK 0x87, QoS 2 PUBREC
//! 0x87 and no PUBREL is expected, QoS 0 nothing. MQTT 3.1.1: the plain
//! PUBACK, and for QoS 2 the plain PUBREC / PUBREL / PUBCOMP flow.
//!
//! A real executable over loopback TCP with a minimal client written here,
//! whose decoder is independent of the product codec.
#![cfg(target_os = "linux")]

use crate::support::{Broker, Client, broker_command, packet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

const V5: u8 = 5;
const V311: u8 = 4;

fn start_broker(name: &str) -> Broker {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-refused-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
    command.args([
        "--db",
        dir.join("store.sqlite").to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
        "--events",
        dir.join("events.jsonl").to_str().unwrap(),
    ]);
    Broker::start(&mut command)
        .in_dir(dir, false)
        .interrupt_on_drop()
}

fn observer(addr: SocketAddr, name: &str) -> Client {
    let mut observer = Client::connect(addr, V5, name);
    observer.subscribe(1, "$SYS/+");
    observer.subscribe(2, "marker");
    observer
}

/// The first PUBLISH the observer reads is the marker: nothing refused
/// before it was routed.
fn only_the_marker(observer: &mut Client, publisher: &mut Client) {
    publisher.publish(9, "marker", 1);
    let (first, puback) = publisher.read();
    assert_eq!(first, 0x40, "the marker's PUBACK");
    assert!(puback.len() == 2 || puback[2] < 0x80, "the marker accepted");
    let (first, body) = observer.read();
    assert_eq!(first & 0xf0, 0x30, "a PUBLISH");
    let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
    assert_eq!(&body[2..2 + len], b"marker", "nothing refused was routed");
}

#[test]
fn mqtt5_publish_on_broker_topics_refused_with_0x87_connection_kept() {
    let broker = start_broker("v5");
    let mut observer = observer(broker.addr, "observer-v5");
    let mut client = Client::connect(broker.addr, V5, "publisher-v5");
    for (id, topic) in [(1u16, "$SYS/x"), (2, "$share/g/t")] {
        client.publish(id, topic, 1);
        let (first, puback) = client.read();
        assert_eq!(
            (first, puback.as_slice()),
            (0x40, &[0, id as u8, 0x87][..]),
            "{topic}"
        );
        client.alive();
    }
    client.publish(3, "$SYS/y", 2);
    let (first, pubrec) = client.read();
    assert_eq!((first, pubrec.as_slice()), (0x50, &[0, 3, 0x87][..]));
    // The exchange ended at the PUBREC: no PUBREL is sent, and the
    // identifier is free again.
    client.alive();
    client.publish(3, "$SYS/z", 2);
    let (first, pubrec) = client.read();
    assert_eq!(
        (first, pubrec.as_slice()),
        (0x50, &[0, 3, 0x87][..]),
        "identifier reused"
    );
    client.publish(0, "$SYS/q0", 0);
    client.alive();
    only_the_marker(&mut observer, &mut client);
}

#[test]
fn mqtt311_publish_on_broker_topics_answered_plainly_not_routed() {
    let broker = start_broker("v311");
    let mut observer = observer(broker.addr, "observer-v311");
    let mut client = Client::connect(broker.addr, V311, "publisher-v311");
    client.publish(1, "$SYS/x", 1);
    let (first, puback) = client.read();
    assert_eq!((first, puback.as_slice()), (0x40, &[0, 1][..]));
    client.publish(2, "$SYS/y", 2);
    let (first, pubrec) = client.read();
    assert_eq!((first, pubrec.as_slice()), (0x50, &[0, 2][..]));
    client.send(&packet(0x62, &2u16.to_be_bytes()));
    let (first, pubcomp) = client.read();
    assert_eq!(
        (first, pubcomp.as_slice()),
        (0x70, &[0, 2][..]),
        "the normal flow ends"
    );
    client.publish(0, "$SYS/q0", 0);
    client.alive();
    only_the_marker(&mut observer, &mut client);
}
