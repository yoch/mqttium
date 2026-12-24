//! CONNECT answers that a `mosquitto.conf` directive decides, against the
//! real executable over loopback TCP, with bytes written and read here: the
//! empty ClientID of an MQTT 3.1.1 Clean Session 0 client on a listener
//! that serves empty ClientIDs (MQTT 3.1.1 MQTT-3.1.3-8), and the Server
//! Keep Alive of `max_keepalive` (MQTT-3.1.2-22, MQTT-3.2.2-22). Every
//! closure is observed passively: nothing is written after the CONNECT. Last,
//! the time of a packet that arrives slowly.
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

/// The Server Keep Alive (property 0x13) of an MQTT 5 CONNACK body.
fn server_keep_alive(connack: &[u8]) -> Option<u16> {
    let (mut i, end) = (3, 3 + usize::from(connack[2]));
    while i < end {
        let id = connack[i];
        i += 1;
        let len = match id {
            0x21 | 0x22 | 0x13 => 2,
            0x27 | 0x11 => 4,
            0x12 => 2 + usize::from(u16::from_be_bytes([connack[i], connack[i + 1]])),
            _ => 1,
        };
        if id == 0x13 {
            return Some(u16::from_be_bytes([connack[i], connack[i + 1]]));
        }
        i += len;
    }
    None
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

/// MQTT-3.1.2-22 with the Keep Alive of the broker: under `max_keepalive
/// 1`, then `max_keepalive 2`, an MQTT 5 client that asks for 60 s, and one
/// that asks for 0 (no Keep Alive), each with a retained Will, are told the
/// maximum in the CONNACK (the guard). The broker then closes each silent
/// connection one and a half times that value after its CONNECT and less
/// than 1 s later: at or after 1.5 s and before 2.5 s, then at or after 3 s
/// and before 4 s, timed from before the TCP connect (so never earlier than
/// the broker's own count). A broker that waits twice the value closes the
/// second pair at 4 s or later. The close is that of a failed network: the
/// Will is published, as a later subscriber to its topic reads.
#[test]
fn the_server_keep_alive_is_the_one_enforced() {
    for maximum in [1u16, 2] {
        let broker = Broker::start(
            &format!("server-keep-alive-{maximum}"),
            &format!("max_keepalive {maximum}\n"),
        );
        let earliest = Duration::from_millis(1_500) * u32::from(maximum);
        let latest = earliest + Duration::from_secs(1);
        for asked in [60u16, 0] {
            let id = format!("server-ka-{maximum}-{asked}");
            let topic = format!("will/{id}");
            // CONNECT: Clean Start, Will Flag, Will Retain, Will QoS 0.
            let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5, 0x02 | 0x04 | 0x20];
            body.extend_from_slice(&asked.to_be_bytes());
            let field = |body: &mut Vec<u8>, bytes: &[u8]| {
                body.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
                body.extend_from_slice(bytes);
            };
            // No CONNECT properties; the ClientID; no Will properties; the
            // Will Topic and Payload.
            body.push(0);
            field(&mut body, id.as_bytes());
            body.push(0);
            field(&mut body, topic.as_bytes());
            field(&mut body, b"gone");
            let mut packet = vec![0x10, u8::try_from(body.len()).unwrap()];
            packet.extend_from_slice(&body);
            // A sample whose CONNACK came late is taken again: the client's
            // own delay would then widen the measured time.
            let mut late = Vec::new();
            let (mut stream, connack, before) = loop {
                assert!(
                    late.len() < 5,
                    "conformance-guard: connack-in-time ({id}: {late:?})"
                );
                let before = Instant::now();
                let mut stream = TcpStream::connect(broker.addr).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream.write_all(&packet).unwrap();
                let (first, connack) = read_packet(&mut stream).expect("the broker's first answer");
                assert!(
                    first == 0x20
                        && connack[1] == 0
                        && server_keep_alive(&connack) == Some(maximum),
                    "conformance-guard: server-keep-alive-announced ({id}: {first:02x} {connack:02x?})"
                );
                if before.elapsed() < Duration::from_millis(200) {
                    break (stream, connack, before);
                }
                late.push(before.elapsed());
            };
            let (closed, after) = closure(&mut stream, latest.saturating_sub(before.elapsed()));
            let at = closed.map(|_| before.elapsed());
            assert!(
                after.is_empty() && at.is_some_and(|at| at >= earliest && at < latest),
                "conformance-assert: server-keep-alive-enforced ({id}: CONNACK {connack:02x?}, read {after:02x?}, closed at {at:?}, want [{earliest:?}, {latest:?}))"
            );
            // A later subscriber to the Will topic reads the retained Will.
            let (mut reader, (first, _)) =
                connect(broker.addr, 5, format!("{id}-reader").as_bytes(), true, 0);
            assert_eq!(first, 0x20, "the reader's CONNACK");
            // SUBSCRIBE: Packet Identifier 1, no properties, the topic at QoS 0.
            let mut subscribe = vec![0, 1, 0];
            field(&mut subscribe, topic.as_bytes());
            subscribe.push(0);
            let mut packet = vec![0x82, u8::try_from(subscribe.len()).unwrap()];
            packet.extend_from_slice(&subscribe);
            reader.write_all(&packet).unwrap();
            let suback = read_packet(&mut reader).map(|(first, _)| first);
            let will = read_packet(&mut reader);
            let mut expected = Vec::new();
            field(&mut expected, topic.as_bytes());
            expected.push(0);
            expected.extend_from_slice(b"gone");
            assert!(
                suback.as_ref().is_ok_and(|first| *first == 0x90)
                    && will
                        .as_ref()
                        .is_ok_and(|(first, body)| *first == 0x31 && *body == expected),
                "conformance-assert: server-keep-alive-enforced ({id}: the Will after the close: SUBACK {suback:?}, then {will:02x?})"
            );
        }
    }
}

/// MQTT-3.2.2-22 under `max_keepalive 1`: an MQTT 5 client that asks for
/// 60 s, and one that asks for 0, are closed when silent within 2.5 s (the
/// guard: the broker uses another Keep Alive than theirs); the CONNACK
/// each received announced that value as the Server Keep Alive, since a
/// broker that sends none must use the client's own.
#[test]
fn a_keep_alive_other_than_the_clients_is_announced() {
    let broker = Broker::start("announced-keep-alive", "max_keepalive 1\n");
    for asked in [60, 0] {
        let id = format!("announced-ka-{asked}");
        let (mut stream, (first, connack)) = connect(broker.addr, 5, id.as_bytes(), true, asked);
        assert!(
            first == 0x20 && connack[1] == 0,
            "conformance-guard: keep-alive-connack ({id}: {first:02x} {connack:02x?})"
        );
        let (closed, _) = closure(&mut stream, Duration::from_millis(2_500));
        assert!(
            closed.is_some(),
            "conformance-guard: keep-alive-other-than-the-clients ({id}: open 2.5 s after its CONNACK)"
        );
        let announced = server_keep_alive(&connack);
        assert!(
            announced == Some(1),
            "conformance-assert: other-keep-alive-announced ({id}: Server Keep Alive {announced:?})"
        );
    }
}

/// A packet that arrives slowly is received whole: each byte starts
/// `mqttiumd_partial_packet_timeout` again, and only its silence closes the
/// connection. A client that has not connected has no such right: its CONNECT,
/// however it advances, must be there `mqttiumd_connect_timeout` after the
/// connection was accepted.
#[test]
fn a_packet_may_arrive_slowly_but_a_connect_has_its_time_in_all() {
    const PAUSE: Duration = Duration::from_millis(300);
    let broker = Broker::start(
        "slow-packets",
        "mqttiumd_partial_packet_timeout 1\nmqttiumd_connect_timeout 1\n",
    );
    let (mut client, _) = connect(broker.addr, 4, b"slow", true, 60);
    // PUBLISH, QoS 1, topic "t", identifier 7.
    let publish = [0x32, 14, 0, 1, b't', 0, 7, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let start = Instant::now();
    for part in publish.chunks(2) {
        std::thread::sleep(PAUSE);
        client.write_all(part).unwrap();
    }
    assert!(start.elapsed() > Duration::from_secs(2));
    assert_eq!(read_packet(&mut client).unwrap(), (0x40, vec![0, 7]));
    let sent = Instant::now();
    client.write_all(&publish[..9]).unwrap();
    let (closed, read) = closure(&mut client, Duration::from_secs(5));
    let closed = closed.map(|_| sent.elapsed());
    let closed = closed.expect("a silent packet is closed");
    assert!(
        closed >= Duration::from_millis(900) && closed < Duration::from_secs(3),
        "{closed:?}"
    );
    assert_eq!(read, [0u8; 0]);

    let opened = Instant::now();
    let mut stranger = TcpStream::connect(broker.addr).unwrap();
    let mut writer = stranger.try_clone().unwrap();
    let writer = std::thread::spawn(move || {
        let mut connect = vec![0x10, 72, 0, 4, b'M', b'Q', b'T', b'T', 4, 2, 0, 60, 0, 60];
        connect.resize(74, b'a');
        for byte in connect {
            if writer.write_all(&[byte]).is_err() {
                break;
            }
            std::thread::sleep(PAUSE / 3);
        }
    });
    let (closed, read) = closure(&mut stranger, Duration::from_secs(5));
    let closed = closed.map(|_| opened.elapsed());
    let closed = closed.expect("a CONNECT that does not end is closed");
    assert!(
        closed >= Duration::from_millis(900) && closed < Duration::from_secs(3),
        "{closed:?}"
    );
    assert_eq!(read, [0u8; 0]);
    writer.join().unwrap();
}
