//! The end of a plain TCP connection whose client ends its write side, read
//! on the wire in both serving modes (reactor threads, and the single-owner
//! mode `--io-threads 0`): the broker still writes what it owes, closes
//! promptly when it owes nothing, records the same close code as before,
//! and a client that ends its stream and reads nothing holds the
//! connection no longer than the existing bounds.
#![cfg(target_os = "linux")]
use crate::recorded;
use crate::support::{
    Broker, broker_command, bytes_field, clean_connect as connect, packet,
    read_short as read_packet,
};

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [&["--io-threads", "2"], &["--io-threads", "0"]];

fn start_broker(mode: &[&str]) -> Broker {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-half-close-wire-{}-{}",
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

fn publish(topic: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(topic, &mut body);
    body.push(0);
    body.extend_from_slice(payload);
    packet(0x30, &body)
}

/// What the client reads to the end of the stream, and when the end came.
fn read_to_end(client: &mut TcpStream) -> (Vec<u8>, Instant) {
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    (rest, Instant::now())
}

/// The client's DISCONNECT, then the end of its write side as libmosquitto
/// sends it (`shutdown(SHUT_WR)`), or no end: the broker closes, the client
/// reads the end of the stream, and the close is the client's.
#[test]
fn a_client_disconnect_then_its_end_closes_the_connection_as_a_client_disconnect() {
    for mode in MODES {
        let broker = start_broker(mode);
        for (n, half_close) in [true, false].into_iter().enumerate() {
            let mut client = broker.connected(b"half-close");
            client.write_all(&[0xe0, 0]).unwrap();
            if half_close {
                client.shutdown(Shutdown::Write).unwrap();
            }
            let (rest, _) = read_to_end(&mut client);
            assert!(rest.is_empty(), "{mode:?}: {rest:02x?}");
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                "client_disconnect",
                "{mode:?}, half-close {half_close}"
            );
        }
    }
}

/// The end of the client's stream with nothing owed to it, between packets
/// or inside one: the broker closes at once, and records the end as before
/// (`eof`, `truncated_packet`).
#[test]
fn a_bare_end_closes_the_connection_promptly_with_its_code() {
    for mode in MODES {
        let broker = start_broker(mode);
        for (n, (bytes, code)) in [(&[][..], "eof"), (&[0x30, 5, 0][..], "truncated_packet")]
            .into_iter()
            .enumerate()
        {
            let mut client = broker.connected(b"bare-end");
            client.write_all(bytes).unwrap();
            let started = Instant::now();
            client.shutdown(Shutdown::Write).unwrap();
            let (rest, at) = read_to_end(&mut client);
            assert!(rest.is_empty(), "{mode:?}: {rest:02x?}");
            let took = at - started;
            assert!(
                took < Duration::from_millis(200),
                "{mode:?}: closed after {took:?}"
            );
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                code,
                "{mode:?}"
            );
        }
    }
}

/// A header the broker refuses (MQTT 5 Malformed Packet), then the end of
/// the client's stream at once: the broker's DISCONNECT 0x81, then the end
/// of the stream; the close keeps the refusal's code.
#[test]
fn a_refused_header_then_the_end_is_answered_with_disconnect_then_the_end() {
    for mode in MODES {
        let broker = start_broker(mode);
        for n in 0..4 {
            let mut client = broker.connected(b"refused");
            client
                .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
                .unwrap();
            client.shutdown(Shutdown::Write).unwrap();
            let (rest, _) = read_to_end(&mut client);
            assert_eq!(rest, [0xe0, 2, 0x81, 0], "{mode:?}, attempt {n}");
            assert_eq!(
                broker.nth_close(n + 1, Duration::from_secs(5)),
                "malformed_header",
                "{mode:?}"
            );
        }
    }
}

/// A subscriber that reads nothing while publications are queued for it,
/// then sends a header the broker refuses and ends its stream: the broker
/// owes it a DISCONNECT it cannot write, and the connection is closed
/// within the existing bounds (the write budget of a frame, the closing
/// fallback), not held by the half-closed transport.
#[test]
fn a_client_that_ends_and_reads_nothing_is_closed_within_the_bounds() {
    const BOUND: Duration = Duration::from_secs(3);
    for mode in MODES {
        let broker = start_broker(mode);
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket.connect(&broker.addr.into()).unwrap();
        let mut subscriber: TcpStream = socket.into();
        subscriber
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        subscriber.write_all(&connect(b"slow")).unwrap();
        let (first, _) = read_packet(&mut subscriber);
        assert_eq!(first, 0x20, "{mode:?}: CONNACK");
        subscriber.write_all(&subscribe(b"flood")).unwrap();
        let (first, _) = read_packet(&mut subscriber);
        assert_eq!(first, 0x90, "{mode:?}: SUBACK");
        let opened = recorded::recorded("the connections", || {
            Some(broker.opened()).filter(|opened| !opened.is_empty())
        });
        assert_eq!(opened.len(), 1, "{mode:?}: set-up: one connection");
        let slow = opened[0].clone();
        let mut publisher = broker.connected(b"publisher");
        let payload = vec![0x55u8; 16 * 1024];
        // Far beyond the socket buffers of both ends and the lane.
        for _ in 0..512 {
            publisher.write_all(&publish(b"flood", &payload)).unwrap();
        }
        // The broker has read them all: until then the reply may still leave
        // behind the few that it has.
        publisher.write_all(&[0xc0, 0]).unwrap();
        assert_eq!(read_packet(&mut publisher).0, 0xd0, "{mode:?}: PINGRESP");
        subscriber
            .write_all(&[0xc0, 0xff, 0xff, 0xff, 0xff, 0xff])
            .unwrap();
        let ended = Instant::now();
        subscriber.shutdown(Shutdown::Write).unwrap();
        // The subscriber's own close, not that of another connection.
        let code = broker.close_of(&slow, BOUND + Duration::from_secs(2));
        let took = ended.elapsed();
        assert!(took < BOUND, "{mode:?}: closed after {took:?} ({code})");
        // Its end of stream or its reset, within the same bound: a read
        // that times out is no end.
        subscriber
            .set_read_timeout(Some(
                BOUND
                    .saturating_sub(ended.elapsed())
                    .max(Duration::from_millis(1)),
            ))
            .unwrap();
        let mut rest = Vec::new();
        match subscriber.read_to_end(&mut rest) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            Err(error) => panic!("{mode:?}: no end of stream within the bound: {error:?} ({code})"),
        }
        let took = ended.elapsed();
        assert!(
            took < BOUND,
            "{mode:?}: stream ended after {took:?} ({code})"
        );
        assert!(
            !rest.ends_with(&[0xe0, 2, 0x81, 0]),
            "{mode:?}: the reply left whole ({code})"
        );
    }
}
