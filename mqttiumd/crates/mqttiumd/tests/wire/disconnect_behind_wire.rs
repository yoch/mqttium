//! A client with a Will fills its receive window with QoS 2 publications,
//! sends one more, which waits for a slot, then a normal DISCONNECT, and
//! ends its stream in the same burst with a FIN: the DISCONNECT
//! was read before the end, the close is the client's, and the Will is not
//! published. In both serving modes, against the executable.
#![cfg(target_os = "linux")]
use crate::recorded;
use crate::support::{Broker, broker_command, bytes_field, packet, read_short as read_packet};

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [&["--io-threads", "2"], &["--io-threads", "0"]];

fn start_broker(mode: &[&str]) -> Broker {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-disconnect-behind-wire-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let mut command = broker_command(env!("CARGO_BIN_EXE_mqttiumd"));
    command.args(mode).args([
        "--db",
        dir.join("store.sqlite").to_str().unwrap(),
        "--listen",
        "127.0.0.1:0",
        "--events",
        dir.join("events.jsonl").to_str().unwrap(),
    ]);
    Broker::start(&mut command).in_dir(dir, false)
}

fn subscribe(topic: &[u8]) -> Vec<u8> {
    let mut body = vec![0, 1, 0];
    bytes_field(topic, &mut body);
    body.push(0);
    packet(0x82, &body)
}

const WILL_TOPIC: &[u8] = b"behind/will";

/// An MQTT 3.1.1 CONNECT with a QoS 1 Will on `WILL_TOPIC`, clean session.
fn connect_311_with_will(client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[4, 0x02 | 0x04 | 0x08]);
    body.extend_from_slice(&60u16.to_be_bytes());
    bytes_field(client_id, &mut body);
    bytes_field(WILL_TOPIC, &mut body);
    bytes_field(b"gone", &mut body);
    packet(0x10, &body)
}

/// An MQTT 3.1.1 QoS 2 PUBLISH of identifier `id` on topic `t`.
fn publish_qos2(id: u16) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"t", &mut body);
    body.extend_from_slice(&id.to_be_bytes());
    body.push(b'v');
    packet(0x34, &body)
}

/// The reset form of this case is witnessed at the runtime level
/// (`runtime_tests/disconnect_behind_deferred.rs`), where the transport is
/// observed to have decoded the burst before the reset: on the wire a
/// reset may legitimately discard bytes the broker has not read yet.
#[test]
fn a_disconnect_behind_a_waiting_publication_then_a_fin_discards_the_will() {
    for mode in MODES {
        let broker = start_broker(mode);
        let mut watcher = broker.connected(b"behind-watcher");
        watcher.write_all(&subscribe(WILL_TOPIC)).unwrap();
        assert_eq!(read_packet(&mut watcher).0, 0x90, "{mode:?}");

        let mut client = TcpStream::connect(broker.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client
            .write_all(&connect_311_with_will(b"behind-311"))
            .unwrap();
        assert_eq!(read_packet(&mut client), (0x20, vec![0, 0]), "{mode:?}");
        let opened = recorded::recorded("the connections", || {
            Some(broker.opened()).filter(|opened| opened.len() >= 2)
        });
        let connection = opened.last().unwrap().clone();
        // Twenty exchanges fill the window, one more waits for a slot, the
        // DISCONNECT is read behind it, then the stream ends.
        let mut burst = Vec::new();
        for id in 1..=21 {
            burst.extend_from_slice(&publish_qos2(id));
        }
        burst.extend_from_slice(&[0xe0, 0]);
        client.write_all(&burst).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest);
        let code = broker.close_of(&connection, Duration::from_secs(5));
        assert_eq!(code, "client_disconnect", "{mode:?}");
        watcher
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut byte = [0u8; 1];
        match watcher.read(&mut byte) {
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            other => {
                panic!("{mode:?}: the Will was published: {other:?} {byte:02x?}")
            }
        }
    }
}
