//! The ClientID's own rules and the password checks on the wire: a rule
//! that reads only the CONNECT and its listener's settings is judged before
//! the CONNECT's password check is queued, so a check that cannot be queued
//! never answers in its place.
//!
//! Users and passwords are made up for the tests; the file is written with
//! the broker's own PBKDF2 at a chosen iteration count.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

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
        "mqttiumd-client-id-busy-wire-{}-{}",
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

/// A stream from the loopback address `source`, its reads bounded.
fn from(source: Ipv4Addr, addr: SocketAddr) -> TcpStream {
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    socket
        .bind(&SocketAddr::new(source.into(), 0).into())
        .unwrap();
    socket.connect(&addr.into()).unwrap();
    let stream: TcpStream = socket.into();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
}

/// What the broker answers `packet` sent from `source`.
fn ask_from(source: Ipv4Addr, addr: SocketAddr, packet: &[u8]) -> Answer {
    let mut stream = from(source, addr);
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

/// A CONNECT at protocol `version` with Keep Alive 60 s, a user name and a
/// password.
fn connect(version: u8, client: &[u8], clean: bool, user: &str, password: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[version, u8::from(clean) << 1 | 0xc0, 0, 60]);
    if version == V5 {
        body.push(0);
    }
    field(client, &mut body);
    field(user.as_bytes(), &mut body);
    field(password, &mut body);
    let mut packet = vec![0x10];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    packet
}

/// A costly user (the ceiling of 300,000 iterations) and `alice`.
const USERS: &[(&str, &str, u32)] = &[("slow", "slow-pw", 300_000), ("alice", "alice-pw", 1_000)];

/// Keeps the password checks of `source` from being queued: twelve
/// CONNECTs of the costly user from three other addresses (taken from
/// `127.1.<last octet of source>.0/24`) occupy the two hashing workers for
/// several checks' time, then those from `source` put it at its bound of
/// pending checks, which their checks, queued behind the others, keep, and
/// of CONNECTs that wait for one (4 and 64; a wrong password each; the
/// connections stay open). Returns the connections, once one past both
/// bounds has its answer, busy.
fn saturate(source: Ipv4Addr, addr: SocketAddr) -> Vec<TcpStream> {
    let costly = |from_address: Ipv4Addr, n: u8| {
        let mut stream = from(from_address, addr);
        stream
            .write_all(&connect(
                V5,
                format!("slow-{n}").as_bytes(),
                true,
                "slow",
                b"bad",
            ))
            .unwrap();
        stream
    };
    let mut pending: Vec<TcpStream> = (0..12u8)
        .map(|n| costly(Ipv4Addr::new(127, 1, source.octets()[3], 1 + n / 4), n))
        .collect();
    std::thread::sleep(Duration::from_millis(50));
    pending.extend((12..92).map(|n| costly(source, n)));
    let until = Instant::now() + Duration::from_secs(5);
    let answered = |stream: &TcpStream| {
        stream.set_nonblocking(true).unwrap();
        stream.peek(&mut [0]).is_ok_and(|read| read == 1)
    };
    while !pending[12..].iter().any(answered) {
        assert!(Instant::now() < until, "no CONNECT was answered busy");
        std::thread::sleep(Duration::from_millis(5));
    }
    pending
}

/// Whether an ordinary CONNECT from `source` at `version`, with a user
/// name and a password, is answered busy (MQTT 5 0x89, MQTT 3.1.1 return
/// code 3), then closed.
fn busy(source: Ipv4Addr, addr: SocketAddr, version: u8) -> bool {
    let answer = ask_from(
        source,
        addr,
        &connect(version, b"ordinary", version == V5, "alice", b"wrong"),
    );
    answer
        == Answer::Refused(if version == V5 {
            vec![0, 0x89, 0]
        } else {
            vec![0, 3]
        })
}

/// What `ask` gets from an address whose password checks cannot be queued. It
/// counts if an ordinary CONNECT of that address was answered busy both before
/// and after: nothing else says that the costly checks held all along. When
/// they ended too early, the next of `sources` is asked: it has none pending.
fn beside_busy_checks<T>(
    sources: std::ops::Range<u8>,
    addr: SocketAddr,
    version: u8,
    ask: impl Fn(Ipv4Addr) -> T,
) -> T {
    for last in sources {
        let source = Ipv4Addr::new(127, 0, 0, last);
        let pending = saturate(source, addr);
        let before = busy(source, addr, version);
        let got = ask(source);
        let after = busy(source, addr, version);
        drop(pending);
        if before && after {
            return got;
        }
        eprintln!("the checks of {source} did not hold: before {before}, after {after}");
    }
    panic!("conformance-guard: checks-busy");
}

/// MQTT 3.1.1 MQTT-3.1.3-8 while the password checks cannot be queued.
/// On a listener with a password file and no anonymous access, costly
/// checks put an address at its bound of pending checks: from it a
/// CleanSession 0 CONNECT with an ordinary ClientId, a user name and a
/// password is answered busy, return code 3, before and after the judged
/// CONNECT (the guard: an attempt counts only so, and the next of five
/// addresses is asked otherwise). The same CONNECT with a zero-byte ClientId
/// is answered by exactly return code 2 (Identifier rejected), then the
/// connection is closed, read passively.
#[test]
fn a_legacy_empty_client_id_with_clean_session_0_is_identifier_rejected_while_checks_are_busy() {
    let broker = start(
        "max_connections 256\npassword_file @PASSWD@\nallow_anonymous false\n",
        USERS,
    );
    let empty = beside_busy_checks(11..16, broker.addr, V311, |source| {
        ask_from(
            source,
            broker.addr,
            &connect(V311, b"", false, "alice", b"wrong"),
        )
    });
    assert!(
        empty == Answer::Refused(vec![0, 2]),
        "conformance-assert: empty-id-code-2-busy-queue ({empty:?})"
    );
}

/// Under `allow_zero_length_clientid false`, while the checks of an
/// address cannot be queued, an empty ClientID from that address is
/// answered by its own refusal, MQTT 5 reason 0x85 and MQTT 3.1.1 return
/// code 2, whatever Clean Start says and with valid credentials, never
/// busy (0x89 / 3); an ordinary ClientID, before and after, still waits
/// for its check, and is answered busy.
#[test]
fn an_empty_client_id_its_rules_refuse_is_never_answered_busy() {
    let broker = start(
        "max_connections 256\npassword_file @PASSWD@\nallow_anonymous false\nallow_zero_length_clientid false\n",
        USERS,
    );
    for (version, sources) in [(V5, 21..26), (V311, 31..36)] {
        let rejected = if version == V5 {
            vec![0, 0x85, 0]
        } else {
            vec![0, 2]
        };
        let answers = beside_busy_checks(sources, broker.addr, version, |source| {
            [true, false].map(|clean| {
                let empty = connect(version, b"", clean, "alice", b"alice-pw");
                (clean, ask_from(source, broker.addr, &empty))
            })
        });
        for (clean, answer) in answers {
            assert_eq!(
                answer,
                Answer::Refused(rejected.clone()),
                "empty v{version} clean {clean}"
            );
        }
    }
}
