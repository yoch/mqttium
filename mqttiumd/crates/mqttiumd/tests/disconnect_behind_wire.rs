//! A client with a Will fills its receive window with QoS 2 publications,
//! sends one more, which waits for a slot, then a normal DISCONNECT, and
//! ends its stream in the same burst (a FIN, or a reset): the DISCONNECT
//! was read before the end, the close is the client's, and the Will is not
//! published. In both serving modes, against the executable.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The two serving modes: reactor threads, and the single owner.
const MODES: [&[&str]; 2] = [&[], &["--io-threads", "0", "--delivery-shards", "0"]];

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(mode: &[&str]) -> Self {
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
        Self { child, addr, dir }
    }

    /// A client past its CONNACK, MQTT 5, with the client identifier `id`.
    fn connected(&self, id: &[u8]) -> TcpStream {
        let mut client = TcpStream::connect(self.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.write_all(&connect(id)).unwrap();
        let (first, body) = read_packet(&mut client);
        assert!(
            first == 0x20 && body[1] == 0,
            "CONNACK {first:02x} {body:02x?}"
        );
        client
    }

    /// The close codes recorded so far, in order.
    fn closed(&self) -> Vec<String> {
        std::fs::read_to_string(self.dir.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == "connection_closed")
            .map(|event| event["details"]["code"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    /// The connections opened so far, in order.
    fn opened(&self) -> Vec<String> {
        self.events("connection_opened")
            .into_iter()
            .map(|event| event["connection"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    /// Waits for the close of `connection` and returns its code.
    fn close_of(&self, connection: &str, limit: Duration) -> String {
        let end = std::time::Instant::now() + limit;
        loop {
            if let Some(event) = self
                .events("connection_closed")
                .into_iter()
                .find(|event| event["connection"].as_str() == Some(connection))
            {
                return event["details"]["code"].as_str().unwrap_or("").to_owned();
            }
            assert!(
                std::time::Instant::now() < end,
                "no close of connection {connection} within {limit:?}: {:?}",
                self.closed()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The events of kind `kind` recorded so far, in order.
    fn events(&self, kind: &str) -> Vec<serde_json::Value> {
        std::fs::read_to_string(self.dir.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["kind"] == kind)
            .collect()
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn bytes_field(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(value.len() as u16).to_be_bytes());
    out.extend_from_slice(value);
}

/// A packet of any length.
fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut length = body.len();
    loop {
        let byte = (length % 128) as u8;
        length /= 128;
        out.push(if length > 0 { byte | 0x80 } else { byte });
        if length == 0 {
            break;
        }
    }
    out.extend_from_slice(body);
    out
}

fn connect(client_id: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    bytes_field(b"MQTT", &mut body);
    body.extend_from_slice(&[5, 0x02]);
    body.extend_from_slice(&60u16.to_be_bytes());
    body.push(0);
    bytes_field(client_id, &mut body);
    packet(0x10, &body)
}

fn subscribe(topic: &[u8]) -> Vec<u8> {
    let mut body = vec![0, 1, 0];
    bytes_field(topic, &mut body);
    body.push(0);
    packet(0x82, &body)
}

/// One packet whose remaining length is below 128: its first byte and body.
fn read_packet(client: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 2];
    client.read_exact(&mut header).unwrap();
    assert!(header[1] < 0x80, "a short packet: {header:02x?}");
    let mut body = vec![0u8; usize::from(header[1])];
    client.read_exact(&mut body).unwrap();
    (header[0], body)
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

fn disconnect_behind_a_waiting_publication(reset: bool) {
    for mode in MODES {
        let broker = Broker::start(mode);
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
        let opened = broker.opened();
        let connection = opened.last().unwrap().clone();
        // Eight exchanges fill the window, the ninth waits for a slot, the
        // DISCONNECT is read behind it, then the stream ends.
        let mut burst = Vec::new();
        for id in 1..=9 {
            burst.extend_from_slice(&publish_qos2(id));
        }
        burst.extend_from_slice(&[0xe0, 0]);
        client.write_all(&burst).unwrap();
        if reset {
            // The broker reads the burst before the reset.
            std::thread::sleep(Duration::from_millis(300));
            let socket = socket2::Socket::from(client);
            socket.set_linger(Some(Duration::ZERO)).unwrap();
            drop(socket);
        } else {
            client.shutdown(Shutdown::Write).unwrap();
            let mut rest = Vec::new();
            let _ = client.read_to_end(&mut rest);
        }
        let code = broker.close_of(&connection, Duration::from_secs(5));
        assert_eq!(code, "client_disconnect", "{mode:?}, reset {reset}");
        watcher
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut byte = [0u8; 1];
        match watcher.read(&mut byte) {
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            other => {
                panic!("{mode:?}, reset {reset}: the Will was published: {other:?} {byte:02x?}")
            }
        }
    }
}

#[test]
fn a_disconnect_behind_a_waiting_publication_then_a_fin_discards_the_will() {
    disconnect_behind_a_waiting_publication(false);
}

#[test]
fn a_disconnect_behind_a_waiting_publication_then_a_reset_discards_the_will() {
    disconnect_behind_a_waiting_publication(true);
}

fn broker_command(binary: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let mut command = std::process::Command::new(binary);
    if let Ok(extra) = std::env::var("MQTTIUMD_TEST_BROKER_ARGS") {
        command.args(extra.split_whitespace());
    }
    command
}
