//! CONNECT answers that a `mosquitto.conf` directive decides, against the
//! real executable over loopback TCP, with bytes written and read here: the
//! empty ClientID of an MQTT 3.1.1 Clean Session 0 client on a listener
//! that serves empty ClientIDs (MQTT 3.1.1 MQTT-3.1.3-8). Every closure is
//! observed passively: nothing is written after the CONNECT.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::time::{Duration, Instant};

/// A broker started from one anonymous listener and `extra`; stopped and
/// reaped on drop.
struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Broker {
    fn start(name: &str, extra: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "mqttiumd-configured-connect-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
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
        Self { child, addr, dir }
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// One packet: its first byte and its body.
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

/// Connects, writes one CONNECT of `level` (5 or 4) with `client_id`,
/// Clean Start / Clean Session `clean` and Keep Alive `keep_alive`, and
/// reads the first packet the broker answers.
fn connect(
    addr: SocketAddr,
    level: u8,
    client_id: &[u8],
    clean: bool,
    keep_alive: u16,
) -> (TcpStream, (u8, Vec<u8>)) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', level];
    body.push(if clean { 0x02 } else { 0 });
    body.extend_from_slice(&keep_alive.to_be_bytes());
    if level == 5 {
        body.push(0);
    }
    body.extend_from_slice(&u16::try_from(client_id.len()).unwrap().to_be_bytes());
    body.extend_from_slice(client_id);
    let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    let first = read_packet(&mut stream).expect("the broker's first answer");
    (stream, first)
}

/// Reads passively until the broker closes the connection or `within` has
/// passed: the time of the closure, or None while it stays open. Packets
/// read on the way are returned too.
fn closure(stream: &mut TcpStream, within: Duration) -> (Option<Duration>, Vec<u8>) {
    let start = Instant::now();
    let mut read = Vec::new();
    loop {
        let left = within.saturating_sub(start.elapsed());
        if left.is_zero() {
            return (None, read);
        }
        stream.set_read_timeout(Some(left)).unwrap();
        match read_packet(stream) {
            Ok((first, _)) => read.push(first),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return (None, read);
            }
            Err(_) => return (Some(start.elapsed()), read),
        }
    }
}

/// MQTT 3.1.1 MQTT-3.1.3-8 on a listener that serves empty ClientIDs
/// (`allow_zero_length_clientid` true, Mosquitto's default): a zero-byte
/// ClientId with CleanSession 1 is served (the guard: the refusal below is
/// the Clean Session rule's, not a refusal of every empty ClientId); with
/// CleanSession 0 it is answered by exactly return code 2 and the
/// connection is then closed, with nothing written after the CONNECT.
#[test]
fn a_legacy_empty_client_id_with_clean_session_0_is_refused_where_empty_ids_are_served() {
    let broker = Broker::start("empty-id", "");
    let (served, (first, body)) = connect(broker.addr, 4, b"", true, 30);
    assert!(
        first == 0x20 && body == [0, 0],
        "conformance-guard: legacy-empty-id-served ({first:02x} {body:02x?})"
    );
    drop(served);
    let (mut refused, (first, body)) = connect(broker.addr, 4, b"", false, 30);
    let (closed, after) = closure(&mut refused, Duration::from_secs(2));
    assert!(
        first == 0x20 && body == [0, 2] && after.is_empty() && closed.is_some(),
        "conformance-assert: empty-id-code-2 ({first:02x} {body:02x?}, then {after:02x?}, closed {closed:?})"
    );
}
