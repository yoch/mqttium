//! `persistent_client_expiration` and `max_keepalive` against the real
//! executable over loopback TCP, with bytes written here, as Mosquitto
//! 2.1.4 answers them (`tests/system/session_bounds_parity.py` runs the
//! same sequences against both brokers). No wait here is longer than two
//! seconds.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
    addr: SocketAddr,
}

impl Broker {
    fn start(dir: &Path, extra: &str) -> Self {
        let conf = dir.join("mosquitto.conf");
        std::fs::write(
            &conf,
            format!(
                "listener 0 127.0.0.1\nallow_anonymous true\npersistence false\nlog_dest file {}\n{extra}",
                dir.join("events.jsonl").display()
            ),
        )
        .unwrap();
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
            .args(["-c", conf.to_str().unwrap()])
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
        Self { child, addr }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-session-bounds-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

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

fn text(value: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value);
}

fn send(stream: &mut TcpStream, first: u8, body: &[u8]) {
    let mut packet = vec![first, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(body);
    stream.write_all(&packet).unwrap();
}

/// A CONNECT and what the client observes.
struct Connect<'a> {
    id: &'a [u8],
    v5: bool,
    clean: bool,
    keep_alive: u16,
    /// MQTT 5 Session Expiry Interval.
    expiry: Option<u32>,
}

impl Connect<'_> {
    const fn new(id: &[u8], v5: bool) -> Connect<'_> {
        Connect {
            id,
            v5,
            clean: false,
            keep_alive: 0,
            expiry: None,
        }
    }

    /// The connection and its CONNACK's body.
    fn send(&self, addr: SocketAddr) -> (TcpStream, Vec<u8>) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let flags = if self.clean { 0x02 } else { 0 };
        let mut body = vec![
            0,
            4,
            b'M',
            b'Q',
            b'T',
            b'T',
            if self.v5 { 5 } else { 4 },
            flags,
        ];
        body.extend_from_slice(&self.keep_alive.to_be_bytes());
        if self.v5 {
            match self.expiry {
                Some(expiry) => {
                    body.extend_from_slice(&[5, 0x11]);
                    body.extend_from_slice(&expiry.to_be_bytes());
                }
                None => body.push(0),
            }
        }
        text(self.id, &mut body);
        send(&mut stream, 0x10, &body);
        let (first, connack) = read_packet(&mut stream).unwrap();
        assert_eq!(first, 0x20, "CONNACK");
        (stream, connack)
    }
}

/// The value of property `id` of an MQTT 5 CONNACK body.
fn property(connack: &[u8], id: u8) -> Option<u32> {
    let (mut i, end) = (3, 3 + usize::from(connack[2]));
    while i < end {
        let this = connack[i];
        i += 1;
        let len = match this {
            0x21 | 0x22 | 0x13 => 2,
            0x27 | 0x11 => 4,
            0x12 => 2 + usize::from(u16::from_be_bytes([connack[i], connack[i + 1]])),
            _ => 1,
        };
        if this == id {
            return Some(
                connack[i..i + len]
                    .iter()
                    .fold(0, |value, byte| value << 8 | u32::from(*byte)),
            );
        }
        i += len;
    }
    None
}

fn subscribe(stream: &mut TcpStream, v5: bool, filter: &[u8]) {
    let mut body = vec![0, 1];
    if v5 {
        body.push(0);
    }
    text(filter, &mut body);
    body.push(1);
    send(stream, 0x82, &body);
    assert_eq!(read_packet(stream).unwrap().0, 0x90, "SUBACK");
}

fn disconnect(mut stream: TcpStream) {
    send(&mut stream, 0xe0, &[]);
}

/// The broker closes the connection within `within`: when, after now.
fn closed_within(stream: &mut TcpStream, within: Duration) -> Option<Duration> {
    let start = Instant::now();
    stream.set_read_timeout(Some(within)).unwrap();
    loop {
        match read_packet(stream) {
            Ok((0xe0, _)) => {}
            Ok(other) => panic!("unexpected packet {other:?}"),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return None;
            }
            Err(_) => return Some(start.elapsed()),
        }
    }
}

/// `persistent_client_expiration 1s`: an MQTT 3.1.1 Clean Session 0
/// session and an MQTT 5 session that asked for 100 s keep their queued
/// message across a quick reconnection and are gone 1.5 s after their
/// disconnection; the MQTT 5 CONNACK announces 1 s (Mosquitto announces
/// nothing: MQTT 5 §3.2.2.3.2).
#[test]
fn persistent_client_expiration_ends_sessions_after_the_configured_time() {
    let dir = temp_dir("expiration");
    let broker = Broker::start(&dir, "persistent_client_expiration 1s\n");
    let v311 = Connect::new(b"pce-311", false);
    let v5 = Connect {
        expiry: Some(100),
        ..Connect::new(b"pce-5", true)
    };
    for client in [&v311, &v5] {
        let (mut stream, connack) = client.send(broker.addr);
        if client.v5 {
            assert_eq!(property(&connack, 0x11), Some(1), "announced interval");
        } else {
            assert_eq!(connack, [0, 0]);
        }
        subscribe(&mut stream, client.v5, b"q/#");
        disconnect(stream);
    }
    let (mut publisher, _) = Connect {
        clean: true,
        ..Connect::new(b"pce-pub", true)
    }
    .send(broker.addr);
    send(
        &mut publisher,
        0x32,
        &[0, 3, b'q', b'/', b'x', 0, 1, 0, b'm'],
    );
    assert_eq!(read_packet(&mut publisher).unwrap().0, 0x40, "PUBACK");
    for client in [&v311, &v5] {
        let (mut stream, connack) = client.send(broker.addr);
        assert_eq!(connack[0], 1, "Session Present on a quick reconnection");
        let (first, _) = read_packet(&mut stream).unwrap();
        assert_eq!(first & 0xf0, 0x30, "the queued message");
        disconnect(stream);
    }
    let (_v5_zero, connack) = Connect {
        expiry: Some(0),
        clean: true,
        ..Connect::new(b"pce-zero", true)
    }
    .send(broker.addr);
    assert_eq!(property(&connack, 0x11), None, "an interval of 0 is kept");
    let lost = Instant::now();
    std::thread::sleep(Duration::from_millis(1_500).saturating_sub(lost.elapsed()));
    for client in [&v311, &v5] {
        let (stream, connack) = client.send(broker.addr);
        assert_eq!(connack[0], 0, "no session 1.5 s after the disconnection");
        disconnect(stream);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// `max_keepalive 1`: an MQTT 5 client that asks for 60 s or 0 is told 1 s
/// (Server Keep Alive) and closed after one and a half times it when
/// silent; one that asks for 1 s is told nothing. An MQTT 3.1.1 client
/// that asks for 60 s or 0 is refused with return code 2 and closed, and
/// its refused CONNECT leaves no session.
#[test]
fn max_keepalive_announces_and_refuses_as_mosquitto() {
    let dir = temp_dir("keepalive");
    let broker = Broker::start(&dir, "max_keepalive 1\n");
    let mut silent = Vec::new();
    for asked in [60, 0] {
        let id = format!("ka5-{asked}");
        let sent = Instant::now();
        let (stream, connack) = Connect {
            keep_alive: asked,
            ..Connect::new(id.as_bytes(), true)
        }
        .send(broker.addr);
        assert_eq!(property(&connack, 0x13), Some(1), "{id}: Server Keep Alive");
        silent.push((id, stream, sent, Instant::now()));
    }
    let (stream, connack) = Connect {
        keep_alive: 1,
        ..Connect::new(b"ka5-1", true)
    }
    .send(broker.addr);
    assert_eq!(property(&connack, 0x13), None);
    disconnect(stream);
    for asked in [60, 0] {
        let id = format!("ka311-{asked}");
        let (mut stream, connack) = Connect {
            keep_alive: asked,
            ..Connect::new(id.as_bytes(), false)
        }
        .send(broker.addr);
        assert_eq!(connack, [0, 2], "{id}: Identifier rejected");
        assert!(closed_within(&mut stream, Duration::from_secs(1)).is_some());
        let (stream, connack) = Connect {
            keep_alive: 1,
            ..Connect::new(id.as_bytes(), false)
        }
        .send(broker.addr);
        assert_eq!(connack, [0, 0], "{id}: no session left by the refusal");
        disconnect(stream);
    }
    for (id, mut stream, sent, connected) in silent {
        let left = Duration::from_millis(2_000).saturating_sub(connected.elapsed());
        assert!(
            closed_within(&mut stream, left).is_some(),
            "{id}: not closed 2 s after its CONNACK"
        );
        assert!(
            sent.elapsed() >= Duration::from_millis(1_500),
            "{id}: closed before one and a half times the Server Keep Alive"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
