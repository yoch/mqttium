//! The ClientID's own rules and the credentials on the wire: a rule that
//! reads only the CONNECT and its listener's settings is judged before the
//! credentials, as Mosquitto 2.1.4 judges the empty ClientID; what reads
//! stored state is judged after them.
//!
//! Users and passwords are made up for the tests; the file is written with
//! the broker's own PBKDF2 at a chosen iteration count.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use mqttiumd::auth::passwd::pbkdf2_sha512;

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Broker {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn scratch() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mqttiumd-client-id-rules-wire-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// A `$7$` line as `mosquitto_passwd` writes it (64-byte salt).
fn passwd_line(user: &str, password: &str, iterations: u32) -> String {
    let salt: Vec<u8> = (0..64u8)
        .map(|i| i.wrapping_mul(7).wrapping_add(user.len() as u8))
        .collect();
    let digest = pbkdf2_sha512(password.as_bytes(), &salt, iterations);
    format!(
        "{user}:$7${iterations}${}${}",
        base64(&salt),
        base64(&digest[..])
    )
}

/// Starts the broker on `conf_tail` after a loopback listener, the password
/// file holding `users` (name, password, iterations).
fn start(conf_tail: &str, users: &[(&str, &str, u32)]) -> Broker {
    let dir = scratch();
    let passwords = dir.join("passwd");
    let lines: Vec<String> = users
        .iter()
        .map(|(user, password, iterations)| passwd_line(user, password, *iterations))
        .collect();
    std::fs::write(&passwords, lines.join("\n") + "\n").unwrap();
    set_private(&passwords);
    let conf = dir.join("mosquitto.conf");
    std::fs::write(
        &conf,
        format!(
            "listener 0 127.0.0.1\nmqttiumd_storage_mode volatile\nlog_dest file {}\n{}",
            dir.join("events.jsonl").display(),
            conf_tail.replace("@PASSWD@", passwords.to_str().unwrap())
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqttiumd"))
        .args(["-c", conf.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn mqttiumd -c");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("readiness");
    let addr = line
        .strip_prefix("mqttiumd ready ")
        .unwrap_or_else(|| panic!("unexpected ready line: {line:?}"))
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    Broker { child, addr, dir }
}

#[cfg(unix)]
fn set_private(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn field(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&u16::try_from(bytes.len()).unwrap().to_be_bytes());
    out.extend_from_slice(bytes);
}

fn varint(mut n: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
}

const V5: u8 = 5;
const V311: u8 = 4;

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    /// A CONNACK (its body), then the connection stayed open.
    Accepted(Vec<u8>),
    /// A CONNACK (its body), then the close.
    Refused(Vec<u8>),
    /// The close without a CONNACK.
    Closed,
}

fn read_packet(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut first = [0u8; 1];
    if stream.read(&mut first).ok()? == 0 {
        return None;
    }
    let mut len = 0usize;
    let mut shift = 0;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).ok()?;
        len |= usize::from(b[0] & 0x7f) << shift;
        shift += 7;
        if b[0] & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body).ok()?;
    Some((first[0], body))
}

fn closed_within(stream: &mut TcpStream, limit: Duration) -> bool {
    stream.set_read_timeout(Some(limit)).unwrap();
    let mut byte = [0u8; 1];
    match stream.read(&mut byte) {
        Ok(0) => true,
        Ok(_) => false,
        Err(e) => !matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ),
    }
}

fn ask(addr: SocketAddr, packet: &[u8]) -> Answer {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(packet).unwrap();
    match read_packet(&mut stream) {
        None => Answer::Closed,
        Some((0x20, body)) => {
            if closed_within(&mut stream, Duration::from_millis(500)) {
                Answer::Refused(body)
            } else {
                Answer::Accepted(body)
            }
        }
        Some((first, body)) => panic!("unexpected packet {first:#x} {body:02x?}"),
    }
}

fn refused(version: u8) -> Answer {
    Answer::Refused(if version == V5 {
        vec![0, 0x87, 0]
    } else {
        vec![0, 5]
    })
}

const USERS: &[(&str, &str, u32)] = &[("alice", "alice-pw", 1_000)];

/// MQTT 3.1.1 MQTT-3.1.3-8 whatever the credentials. On a listener with a
/// password file and no anonymous access, a CleanSession 0 CONNECT with an
/// ordinary ClientId and a wrong password is refused with return code 5
/// (the guard: these credentials fail). The same CONNECT with a zero-byte
/// ClientId, with that wrong password and with no credentials at all, is
/// answered by exactly return code 2 (Identifier rejected), then the
/// connection is closed, read passively.
#[test]
fn a_legacy_empty_client_id_with_clean_session_0_is_identifier_rejected_whatever_the_credentials() {
    let broker = start("password_file @PASSWD@\nallow_anonymous false\n", USERS);
    // A level-4 CONNECT, CleanSession 0, Keep Alive 60 s.
    let legacy = |client: &[u8], credentials: Option<(&str, &[u8])>| {
        let mut body = Vec::new();
        field(b"MQTT", &mut body);
        body.extend_from_slice(&[V311, if credentials.is_some() { 0xc0 } else { 0 }, 0, 60]);
        field(client, &mut body);
        if let Some((user, password)) = credentials {
            field(user.as_bytes(), &mut body);
            field(password, &mut body);
        }
        let mut packet = vec![0x10];
        varint(body.len(), &mut packet);
        packet.extend_from_slice(&body);
        packet
    };
    let wrong = Some(("alice", &b"wrong"[..]));
    let guard = ask(broker.addr, &legacy(b"ordinary", wrong));
    assert!(
        guard == Answer::Refused(vec![0, 5]),
        "conformance-guard: credentials-fail ({guard:?})"
    );
    for (label, credentials) in [("wrong password", wrong), ("no credentials", None)] {
        let answer = ask(broker.addr, &legacy(b"", credentials));
        assert!(
            answer == Answer::Refused(vec![0, 2]),
            "conformance-assert: empty-id-code-2-failing-credentials ({label}: {answer:?})"
        );
    }
}

/// The rules of a CONNECT that read only its own bytes and its listener's
/// settings are judged before its credentials, as Mosquitto 2.1.4 judges
/// the empty ClientID; what reads stored state (an identifier assigned,
/// a session's owner) is judged after them. Credentials that fail (a
/// wrong password, none) on a listener without anonymous access:
/// - `allow_zero_length_clientid false`: an empty ClientID is refused as
///   such, return code 2 / reason 0x85, whatever Clean Start says
///   (Mosquitto: 2 / 0x80, the stated difference of 0x85);
/// - `allow_zero_length_clientid true`: an MQTT 5 empty ClientID and an
///   MQTT 3.1.1 one with CleanSession 1 are refused on the credentials
///   (5 / 0x87, as Mosquitto): no identifier is assigned first;
/// - a ClientID above `mqttiumd_max_client_id_bytes`, 1,024 by default, is
///   refused as such too, whatever `allow_zero_length_clientid` says
///   (Mosquitto has no such bound).
#[test]
fn the_client_id_rules_of_the_connect_precede_the_credentials() {
    let packet = |version: u8, client: &[u8], clean: bool, credentials: Option<&[u8]>| {
        let mut body = Vec::new();
        field(b"MQTT", &mut body);
        let flags = u8::from(clean) << 1 | if credentials.is_some() { 0xc0 } else { 0 };
        body.extend_from_slice(&[version, flags, 0, 60]);
        if version == V5 {
            body.push(0);
        }
        field(client, &mut body);
        if let Some(password) = credentials {
            field(b"alice", &mut body);
            field(password, &mut body);
        }
        let mut packet = vec![0x10];
        varint(body.len(), &mut packet);
        packet.extend_from_slice(&body);
        packet
    };
    let code = |version: u8, reason: u8, code: u8| {
        Answer::Refused(if version == V5 {
            vec![0, reason, 0]
        } else {
            vec![0, code]
        })
    };
    let long = vec![b'x'; 1025];
    for zero_allowed in [false, true] {
        let broker = start(
            &format!(
                "password_file @PASSWD@\nallow_anonymous false\nallow_zero_length_clientid {zero_allowed}\n"
            ),
            USERS,
        );
        for version in [V5, V311] {
            for clean in [false, true] {
                for credentials in [Some(&b"wrong"[..]), None] {
                    let empty = ask(broker.addr, &packet(version, b"", clean, credentials));
                    let want = if !zero_allowed || (version == V311 && !clean) {
                        code(version, 0x85, 2)
                    } else {
                        refused(version)
                    };
                    assert_eq!(
                        empty, want,
                        "empty v{version} clean {clean} zero {zero_allowed} {credentials:?}"
                    );
                    let long = ask(broker.addr, &packet(version, &long, clean, credentials));
                    assert_eq!(
                        long,
                        code(version, 0x85, 2),
                        "long v{version} clean {clean} {credentials:?}"
                    );
                }
            }
        }
    }
}
