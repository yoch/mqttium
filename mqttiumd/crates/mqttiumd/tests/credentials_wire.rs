//! `password_file` on the wire: who connects with which credentials, the
//! answer to a refusal, and the hashing pool under a flood of costly
//! CONNECTs. The expected answers are those Mosquitto 2.1.4 gave to the
//! same CONNECTs on the same configuration.
//!
//! Users and passwords are made up for the tests; the file is written with
//! the broker's own PBKDF2 at a chosen iteration count.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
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
        "mqttiumd-credentials-wire-{}-{}",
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

/// A CONNECT (Clean Start) with the given credentials; `None` leaves the
/// flag clear.
fn connect(version: u8, client: &str, user: Option<&str>, password: Option<&[u8]>) -> Vec<u8> {
    let mut flags = 0x02;
    if user.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[version, flags, 0, 60]);
    if version == V5 {
        body.push(0);
    }
    field(client.as_bytes(), &mut body);
    if let Some(user) = user {
        field(user.as_bytes(), &mut body);
    }
    if let Some(password) = password {
        field(password, &mut body);
    }
    let mut packet = vec![0x10];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    packet
}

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

fn accepted(answer: &Answer) -> bool {
    matches!(answer, Answer::Accepted(body) if body.get(1) == Some(&0))
}

const USERS: &[(&str, &str, u32)] = &[("alice", "alice-pw", 1_000), ("empty", "", 1_000)];

/// The (user, password) matrix of the Mosquitto 2.1.4 run, MQTT 5 and
/// 3.1.1, with and without anonymous access. Pins who is anonymous, that
/// every refusal is the same answer (0x87 / 5) and that there is no fallback
/// to anonymous for a refused user.
#[test]
fn credential_matrix_as_mosquitto() {
    #[derive(Clone, Copy)]
    enum Want {
        Ok,
        No,
        /// MQTT 3.1.1: a Password without a User Name is closed without a
        /// CONNACK; MQTT 5: as the given answer.
        LegacyClosed(bool),
    }
    use Want::{LegacyClosed, No, Ok};
    // (label, user, password, without anonymous, with anonymous)
    type Case = (
        &'static str,
        Option<&'static str>,
        Option<&'static [u8]>,
        Want,
        Want,
    );
    let cases: [Case; 9] = [
        ("none", None, None, No, Ok),
        ("empty user", Some(""), None, No, Ok),
        (
            "password alone",
            None,
            Some(b"x"),
            LegacyClosed(false),
            LegacyClosed(true),
        ),
        ("good", Some("alice"), Some(b"alice-pw"), Ok, Ok),
        ("bad password", Some("alice"), Some(b"wrong"), No, No),
        ("unknown user", Some("zed"), Some(b"x"), No, No),
        ("user without password", Some("alice"), None, No, No),
        ("empty user and password", Some(""), Some(b""), No, Ok),
        ("empty password", Some("empty"), Some(b""), No, No),
    ];
    for anonymous in [false, true] {
        let broker = start(
            &format!("password_file @PASSWD@\nallow_anonymous {anonymous}\n"),
            USERS,
        );
        for version in [V5, V311] {
            for (label, user, password, without, with) in cases {
                let want = if anonymous { with } else { without };
                let answer = ask(broker.addr, &connect(version, "matrix", user, password));
                match want {
                    Ok => assert!(
                        accepted(&answer),
                        "{label} v{version} anonymous {anonymous}: {answer:?}"
                    ),
                    No => assert_eq!(
                        answer,
                        refused(version),
                        "{label} v{version} anonymous {anonymous}"
                    ),
                    LegacyClosed(v5_ok) => {
                        if version == V311 {
                            assert_eq!(answer, Answer::Closed, "{label} anonymous {anonymous}");
                        } else if v5_ok {
                            assert!(
                                accepted(&answer),
                                "{label} anonymous {anonymous}: {answer:?}"
                            );
                        } else {
                            assert_eq!(answer, refused(version), "{label} anonymous {anonymous}");
                        }
                    }
                }
            }
        }
    }
}

/// On a listener without a password file, credentials are ignored: an
/// anonymous listener admits whatever they hold (Mosquitto 2.1.4).
#[test]
fn without_a_password_file_credentials_are_ignored() {
    let open = start("allow_anonymous true\n", &[]);
    for version in [V5, V311] {
        let answer = ask(
            open.addr,
            &connect(version, "ignored", Some("nobody"), Some(b"x")),
        );
        assert!(accepted(&answer), "v{version}: {answer:?}");
    }
}

/// The password is every byte sent: a NUL does not end it.
#[test]
fn the_password_is_every_byte_sent() {
    let broker = start("password_file @PASSWD@\nallow_anonymous false\n", USERS);
    let answer = ask(
        broker.addr,
        &connect(V5, "nul", Some("alice"), Some(b"alice-pw\0junk")),
    );
    assert_eq!(answer, refused(V5));
}

/// A stream from a chosen loopback address (the per-source bound).
fn from(source: Ipv4Addr, addr: SocketAddr) -> TcpStream {
    let socket = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
    socket
        .bind(&SocketAddr::new(IpAddr::V4(source), 0).into())
        .unwrap();
    socket.connect(&addr.into()).unwrap();
    socket.into()
}

/// The fifth CONNECT from one address while four of its checks are pending
/// is answered "busy" at once (0x89 / 3); another address is not affected.
#[test]
fn per_source_bound_answers_busy() {
    // The end-to-end shape only: the exact occupancy (the fifth check of an
    // address refused while four are pending and the global queue has room,
    // a slot given back at its verdict) is established where admission and
    // release are observed, `check_retry_order::the_per_source_bound_refuses_the_fifth_check_of_an_address`.
    // Here four slow checks of one address are pending, then probes of the
    // address are read to their answer, one after the other, until one is
    // answered busy; a probe served meanwhile is let go.
    let broker = start(
        "password_file @PASSWD@\nallow_anonymous false\nmqttiumd_connect_timeout 30\n",
        &[("slow", "slow-pw", 200_000), ("alice", "alice-pw", 1_000)],
    );
    let source = Ipv4Addr::new(127, 0, 0, 7);
    let mut pending = Vec::new();
    for n in 0..4 {
        let mut stream = from(source, broker.addr);
        stream
            .write_all(&connect(
                V5,
                &format!("slow-{n}"),
                Some("slow"),
                Some(b"bad"),
            ))
            .unwrap();
        pending.push(stream);
    }
    let mut probe = 0;
    for (version, busy) in [(V5, vec![0, 0x89, 0]), (V311, vec![0, 3])] {
        loop {
            assert!(probe < 64, "v{version}: never answered busy");
            probe += 1;
            let mut fifth = from(source, broker.addr);
            fifth
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            fifth
                .write_all(&connect(
                    version,
                    &format!("fifth-{probe}"),
                    Some("alice"),
                    Some(b"alice-pw"),
                ))
                .unwrap();
            let (first, body) = read_packet(&mut fifth).expect("an answer to the probe");
            if first == 0x20 && body == busy {
                break;
            }
            // Served: its check ran before four were pending.
            assert_eq!((first, body.get(1)), (0x20, Some(&0)), "v{version}");
        }
    }
    // Another address is not affected: served, not answered busy.
    let mut other = from(Ipv4Addr::new(127, 0, 0, 8), broker.addr);
    other
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    other
        .write_all(&connect(V5, "other", Some("alice"), Some(b"alice-pw")))
        .unwrap();
    let (first, body) = read_packet(&mut other).expect("an answer");
    assert_eq!((first, body.get(1)), (0x20, Some(&0)), "another address");
    // Once its connections have gone, their checks stop and the address
    // connects again (as soon as the broker has read their ends).
    drop(pending);
    let until = Instant::now() + Duration::from_secs(3);
    loop {
        let mut again = from(source, broker.addr);
        again
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        again
            .write_all(&connect(V5, "again", Some("alice"), Some(b"alice-pw")))
            .unwrap();
        let code = read_packet(&mut again).map(|(_, body)| body.get(1).copied());
        if code == Some(Some(0)) {
            break;
        }
        assert_eq!(
            code,
            Some(Some(0x89)),
            "only busy until the slots are released"
        );
        assert!(
            Instant::now() < until,
            "the address's slots were never released"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// 64 costly bad CONNECTs, each closed after 100 ms, from many addresses:
/// a valid CONNECT that follows them still finishes within a second, and
/// the broker's journal holds no credential.
#[test]
fn a_flood_of_costly_connects_does_not_starve_a_good_one() {
    // The promise checked: a check whose connection has gone holds no
    // place once the broker has read that connection's end. The order in
    // which the broker reads different sockets is its own, so the test
    // waits until the journal holds the 64 ends before the valid CONNECT,
    // which must then be accepted within a second.
    //
    // Were a gone client's check to keep its worker, the valid CONNECT
    // would wait until a flood check ends. How long that is depends on the
    // build and the machine, so the bound is also derived from the cost of
    // one flood check measured here (the same hash, a tenth of its count,
    // the least of two): the valid CONNECT is answered within half of what
    // remains of that check once the flood is closed, and within a second.
    // Where that half is under 200 ms (an optimised build), a gone
    // client's check cannot be told from none by time, and only the
    // second is checked.
    const ITERATIONS: u32 = 200_000;
    let check_cost = (0..2)
        .map(|_| {
            let started = Instant::now();
            std::hint::black_box(pbkdf2_sha512(b"calibration", &[0; 64], ITERATIONS / 10));
            started.elapsed() * 10
        })
        .min()
        .unwrap();
    // Every connection of the flood is accepted: under the connection
    // bound of the instrumented build (16) the others would be refused at
    // accept, which ends no connection, and the flood would be smaller
    // than stated.
    let broker = start(
        "max_connections 128\npassword_file @PASSWD@\nallow_anonymous false\n",
        &[
            ("slow", "slow-secret-pw", ITERATIONS),
            ("alice", "alice-secret-pw", 1_000),
        ],
    );
    let flood_started = Instant::now();
    let mut flood = Vec::new();
    for n in 0..64u8 {
        let mut stream = from(Ipv4Addr::new(127, 0, 1, n + 1), broker.addr);
        stream
            .write_all(&connect(
                V5,
                &format!("flood-{n}"),
                Some("slow"),
                Some(b"bad-secret"),
            ))
            .unwrap();
        flood.push((Instant::now(), stream));
    }
    // Each is closed by its client after 100 ms.
    for (at, stream) in flood {
        let wait = Duration::from_millis(100).saturating_sub(at.elapsed());
        std::thread::sleep(wait);
        drop(stream);
    }
    // The journal's complete records: what follows the last newline is a
    // record still being written.
    let journal = || {
        let text = std::fs::read_to_string(broker.dir.join("events.jsonl")).unwrap_or_default();
        let end = text.rfind('\n').map_or(0, |at| at + 1);
        text[..end].to_owned()
    };
    let ends = Instant::now() + Duration::from_secs(5);
    loop {
        let read = journal()
            .lines()
            .filter(|line| line.contains("\"kind\":\"connection_closed\""))
            .count();
        if read >= 64 {
            break;
        }
        assert!(
            Instant::now() < ends,
            "the broker read {read} of the 64 closes"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // A flood check began after the flood's first CONNECT: a worker it
    // held would be held this long yet, at least.
    let held = check_cost.saturating_sub(flood_started.elapsed());
    let bound = Some(held / 2)
        .filter(|half| *half >= Duration::from_millis(200))
        .map_or(Duration::from_secs(1), |half| {
            half.min(Duration::from_secs(1))
        });
    // The time to the CONNACK; whether the connection then stays open is
    // judged after.
    let started = Instant::now();
    let mut good = TcpStream::connect(broker.addr).unwrap();
    good.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    good.write_all(&connect(
        V5,
        "good",
        Some("alice"),
        Some(b"alice-secret-pw"),
    ))
    .unwrap();
    let connack = read_packet(&mut good);
    let waited = started.elapsed();
    let answer = match connack {
        None => Answer::Closed,
        Some((0x20, body)) if closed_within(&mut good, Duration::from_millis(500)) => {
            Answer::Refused(body)
        }
        Some((0x20, body)) => Answer::Accepted(body),
        Some((first, body)) => panic!("unexpected packet {first:#x} {body:02x?}"),
    };
    assert!(accepted(&answer), "{answer:?}");
    assert!(
        waited < bound,
        "a valid CONNECT waited {waited:?} behind the flood (bound {bound:?})"
    );
    let journal = std::fs::read(broker.dir.join("events.jsonl")).unwrap_or_default();
    let text = String::from_utf8_lossy(&journal);
    for secret in ["alice-secret-pw", "bad-secret", "slow-secret-pw"] {
        assert!(!text.contains(secret), "a password reached the journal");
    }
}

/// 200 bad CONNECTs while a subscriber keeps receiving a publication every
/// 10 ms: none of its messages is late by more than half a second.
#[test]
fn a_flood_of_bad_connects_does_not_stall_delivery() {
    // The listener admits the whole flood, the publisher and the
    // subscriber: under the connection bound of the instrumented build
    // (16) most of the flood would be refused at accept rather than read
    // and refused, and the publisher could be refused with it.
    let broker = start(
        "max_connections 256\npassword_file @PASSWD@\nallow_anonymous true\n",
        &[("slow", "slow-pw", 200_000)],
    );
    let mut subscriber = TcpStream::connect(broker.addr).unwrap();
    subscriber
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    subscriber
        .write_all(&connect(V5, "sub", None, None))
        .unwrap();
    assert_eq!(read_packet(&mut subscriber).unwrap().0, 0x20);
    // SUBSCRIBE 1 "t" QoS 0.
    subscriber
        .write_all(&[0x82, 7, 0, 1, 0, 0, 1, b't', 0])
        .unwrap();
    assert_eq!(read_packet(&mut subscriber).unwrap().0, 0x90);
    let publisher_addr = broker.addr;
    let publisher = std::thread::spawn(move || {
        let mut publisher = TcpStream::connect(publisher_addr).unwrap();
        publisher
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        publisher
            .write_all(&connect(V5, "pub", None, None))
            .unwrap();
        assert_eq!(read_packet(&mut publisher).unwrap().0, 0x20);
        for n in 0..150u8 {
            // PUBLISH QoS 0 "t" with an empty property set.
            publisher.write_all(&[0x30, 5, 0, 1, b't', 0, n]).unwrap();
            std::thread::sleep(Duration::from_millis(10));
        }
    });
    let flood = std::thread::spawn(move || {
        let mut streams = Vec::new();
        for n in 0..200u32 {
            let source = Ipv4Addr::new(127, 0, 2 + (n / 250) as u8, (n % 250) as u8 + 1);
            let mut stream = from(source, publisher_addr);
            let _ = stream.write_all(&connect(V5, &format!("bad-{n}"), Some("slow"), Some(b"x")));
            streams.push(stream);
        }
        std::thread::sleep(Duration::from_secs(1));
    });
    let mut last = Instant::now();
    let mut worst = Duration::ZERO;
    for n in 0..150u8 {
        let (first, body) = read_packet(&mut subscriber).expect("publication");
        assert_eq!(first >> 4, 3);
        assert_eq!(body.last(), Some(&n));
        worst = worst.max(last.elapsed());
        last = Instant::now();
    }
    publisher.join().unwrap();
    flood.join().unwrap();
    assert!(
        worst < Duration::from_millis(500),
        "a publication waited {worst:?}"
    );
}

// -- The conformance statements on the credential fields of CONNECT --------

/// With its flag set, the User Name is read from the payload: a CONNECT
/// that carries a User Name and a Password is judged on that pair (a
/// password-file broker admits it, not with another User Name). The answer
/// to the right pair. The guard asks only that the other pair is not
/// admitted: a broker that misreads the flag closes that CONNECT as
/// malformed, and the right pair's answer then decides the claim. The
/// refusal itself (0x87, return code 5) is pinned by
/// `credential_matrix_as_mosquitto` ("unknown user", "bad password").
fn flagged_user_name(version: u8) -> Answer {
    let broker = start("password_file @PASSWD@\nallow_anonymous false\n", USERS);
    let wrong = ask(
        broker.addr,
        &connect(
            version,
            "flagged-user-wrong",
            Some("zed"),
            Some(b"alice-pw"),
        ),
    );
    assert!(
        !accepted(&wrong),
        "conformance-guard: another user name is not admitted ({wrong:?})"
    );
    ask(
        broker.addr,
        &connect(version, "flagged-user", Some("alice"), Some(b"alice-pw")),
    )
}

/// With its flag set, the Password is read from the payload. The answer to
/// the right Password. The guard asks only that another Password is not
/// admitted, as in `flagged_user_name`.
fn flagged_password(version: u8) -> Answer {
    let broker = start("password_file @PASSWD@\nallow_anonymous false\n", USERS);
    let wrong = ask(
        broker.addr,
        &connect(
            version,
            "flagged-password-wrong",
            Some("alice"),
            Some(b"wrong"),
        ),
    );
    assert!(
        !accepted(&wrong),
        "conformance-guard: another password is not admitted ({wrong:?})"
    );
    ask(
        broker.addr,
        &connect(
            version,
            "flagged-password",
            Some("alice"),
            Some(b"alice-pw"),
        ),
    )
}

/// The answers to CONNECTs whose User Name is not well-formed UTF-8 (an
/// overlong '/', a surrogate), where any client may connect anonymously.
fn ill_formed_user_names(version: u8) -> Vec<(&'static str, Answer)> {
    let broker = start("allow_anonymous true\n", &[]);
    let control = ask(
        broker.addr,
        &connect(version, "well-formed-user", Some("caf\u{e9}"), None),
    );
    assert!(
        accepted(&control),
        "conformance-guard: a well-formed User Name is admitted ({control:?})"
    );
    let mut answers = Vec::new();
    for (label, user) in [
        ("overlong", &b"a\xc0\xafb"[..]),
        ("surrogate", &b"a\xed\xa0\x80b"[..]),
    ] {
        let mut body = Vec::new();
        field(b"MQTT", &mut body);
        body.extend_from_slice(&[version, 0x02 | 0x80, 0, 60]);
        if version == V5 {
            body.push(0);
        }
        field(b"ill-formed-user", &mut body);
        field(user, &mut body);
        let mut packet = vec![0x10];
        varint(body.len(), &mut packet);
        packet.extend_from_slice(&body);
        answers.push((label, ask(broker.addr, &packet)));
    }
    answers
}

#[test]
fn a_flagged_user_name_is_read() {
    // A listener that admits any client and ignores credentials (no
    // password file): the CONNECT below with the User Name Flag clear is
    // admitted (the guard), so only the missing User Name can refuse it.
    let broker = start("allow_anonymous true\n", &[]);
    let admitted = ask(broker.addr, &connect(V5, "absent-user-guard", None, None));
    assert!(
        accepted(&admitted),
        "conformance-guard: absent-user-admitted-without-the-flag ({admitted:?})"
    );
    // The same CONNECT with the User Name Flag set: the payload ends where
    // the User Name should be. Nothing is written after it; the answer is
    // read passively until the close or 5 s.
    let mut packet = connect(V5, "absent-user-check", None, None);
    assert_eq!(packet[9] & 0x80, 0, "the Connect Flags byte");
    packet[9] |= 0x80;
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&packet).unwrap();
    let mut seen = Vec::new();
    let closed = loop {
        match stream.peek(&mut [0u8; 1]) {
            Ok(0) => break true,
            Ok(_) => match read_packet(&mut stream) {
                Some(read) => seen.push(read),
                None => break true,
            },
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break false;
            }
            Err(_) => break true,
        }
    };
    assert!(
        closed
            && match seen.as_slice() {
                [] => true,
                [(0x20, connack)] => connack.get(1).is_some_and(|code| *code >= 0x80),
                _ => false,
            },
        "conformance-assert: user-name-read (User Name Flag 1 and no User Name: read {seen:02x?}, closed {closed}; want the close, after at most a CONNACK of reason 0x80 or above)"
    );
    // The User Name, when present, is the one judged: a password-file
    // listener admits the right pair and not another.
    let present = flagged_user_name(V5);
    assert!(
        accepted(&present),
        "the User Name present is the one judged ({present:?})"
    );
}

#[test]
fn a_flagged_password_is_read() {
    // A listener that admits any client and ignores credentials (no
    // password file): the CONNECT below with the Password Flag clear is
    // admitted (the guard), so only the missing Password can refuse it.
    let broker = start("allow_anonymous true\n", &[]);
    let admitted = ask(
        broker.addr,
        &connect(V5, "absent-password-guard", Some("alice"), None),
    );
    assert!(
        accepted(&admitted),
        "conformance-guard: absent-password-admitted-without-the-flag ({admitted:?})"
    );
    // The same CONNECT with the Password Flag set: the payload ends where
    // the Password should be. Nothing is written after it; the answer is
    // read passively until the close or 5 s.
    let mut packet = connect(V5, "absent-password-check", Some("alice"), None);
    assert_eq!(packet[9] & 0x40, 0, "the Connect Flags byte");
    packet[9] |= 0x40;
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&packet).unwrap();
    let mut seen = Vec::new();
    let closed = loop {
        match stream.peek(&mut [0u8; 1]) {
            Ok(0) => break true,
            Ok(_) => match read_packet(&mut stream) {
                Some(read) => seen.push(read),
                None => break true,
            },
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break false;
            }
            Err(_) => break true,
        }
    };
    assert!(
        closed
            && match seen.as_slice() {
                [] => true,
                [(0x20, connack)] => connack.get(1).is_some_and(|code| *code >= 0x80),
                _ => false,
            },
        "conformance-assert: password-read (Password Flag 1 and no Password: read {seen:02x?}, closed {closed}; want the close, after at most a CONNACK of reason 0x80 or above)"
    );
    // The Password, when present, is the one judged: a password-file
    // listener admits the right pair and not another.
    let present = flagged_password(V5);
    assert!(
        accepted(&present),
        "the Password present is the one judged ({present:?})"
    );
}

#[test]
fn an_ill_formed_user_name_is_refused() {
    for (label, answer) in ill_formed_user_names(V5) {
        assert!(
            answer == Answer::Closed || answer == Answer::Refused(vec![0, 0x81, 0]),
            "conformance-assert: user-name-utf8-refused ({label} User Name: {answer:?})"
        );
    }
}

#[test]
fn a_legacy_flagged_user_name_is_read() {
    // A listener that admits any client and ignores credentials (no
    // password file): the CONNECT below with the User Name Flag clear is
    // admitted (the guard), so only the missing User Name can refuse it.
    let broker = start("allow_anonymous true\n", &[]);
    let admitted = ask(
        broker.addr,
        &connect(V311, "legacy-absent-user-guard", None, None),
    );
    assert!(
        accepted(&admitted),
        "conformance-guard: legacy-absent-user-admitted-without-the-flag ({admitted:?})"
    );
    // The same CONNECT with the User Name Flag set: the payload ends where
    // the User Name should be. Nothing is written after it; the answer is
    // read passively until the close or 5 s.
    let mut packet = connect(V311, "legacy-absent-user-check", None, None);
    assert_eq!(packet[9] & 0x80, 0, "the Connect Flags byte");
    packet[9] |= 0x80;
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&packet).unwrap();
    let mut seen = Vec::new();
    let closed = loop {
        match stream.peek(&mut [0u8; 1]) {
            Ok(0) => break true,
            Ok(_) => match read_packet(&mut stream) {
                Some(read) => seen.push(read),
                None => break true,
            },
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break false;
            }
            Err(_) => break true,
        }
    };
    assert!(
        closed && seen.is_empty(),
        "conformance-assert: legacy-user-name-read (User Name Flag 1 and no User Name: read {seen:02x?}, closed {closed}; want the close without a CONNACK)"
    );
    // The User Name, when present, is the one judged: a password-file
    // listener admits the right pair and not another.
    let present = flagged_user_name(V311);
    assert!(
        accepted(&present),
        "the User Name present is the one judged ({present:?})"
    );
}

#[test]
fn a_legacy_flagged_password_is_read() {
    // A listener that admits any client and ignores credentials (no
    // password file): the CONNECT below with the Password Flag clear is
    // admitted (the guard), so only the missing Password can refuse it.
    let broker = start("allow_anonymous true\n", &[]);
    let admitted = ask(
        broker.addr,
        &connect(V311, "legacy-absent-password-guard", Some("alice"), None),
    );
    assert!(
        accepted(&admitted),
        "conformance-guard: legacy-absent-password-admitted-without-the-flag ({admitted:?})"
    );
    // The same CONNECT with the Password Flag set: the payload ends where
    // the Password should be. Nothing is written after it; the answer is
    // read passively until the close or 5 s.
    let mut packet = connect(V311, "legacy-absent-password-check", Some("alice"), None);
    assert_eq!(packet[9] & 0x40, 0, "the Connect Flags byte");
    packet[9] |= 0x40;
    let mut stream = TcpStream::connect(broker.addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&packet).unwrap();
    let mut seen = Vec::new();
    let closed = loop {
        match stream.peek(&mut [0u8; 1]) {
            Ok(0) => break true,
            Ok(_) => match read_packet(&mut stream) {
                Some(read) => seen.push(read),
                None => break true,
            },
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break false;
            }
            Err(_) => break true,
        }
    };
    assert!(
        closed && seen.is_empty(),
        "conformance-assert: legacy-password-read (Password Flag 1 and no Password: read {seen:02x?}, closed {closed}; want the close without a CONNACK)"
    );
    // The Password, when present, is the one judged: a password-file
    // listener admits the right pair and not another.
    let present = flagged_password(V311);
    assert!(
        accepted(&present),
        "the Password present is the one judged ({present:?})"
    );
}

#[test]
fn a_legacy_ill_formed_user_name_is_closed_without_connack() {
    for (label, answer) in ill_formed_user_names(V311) {
        assert_eq!(
            answer,
            Answer::Closed,
            "conformance-assert: legacy-user-name-utf8-closed ({label} User Name)"
        );
    }
}

/// A persistent MQTT 5 CONNECT (Clean Start 0, Session Expiry 60 s) of
/// `user`.
fn persistent(client: &str, user: &str, password: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[V5, 0x80 | 0x40, 0, 60]);
    body.extend_from_slice(&[5, 0x11, 0, 0, 0, 60]);
    field(client.as_bytes(), &mut body);
    field(user.as_bytes(), &mut body);
    field(password, &mut body);
    let mut packet = vec![0x10];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    packet
}

/// The session a user opened carries that user as its owner: another user
/// presenting its ClientID is refused (0x87) and the owner resumes it.
#[test]
fn a_session_belongs_to_the_user_who_opened_it() {
    let broker = start(
        "password_file @PASSWD@\nallow_anonymous false\n",
        &[("alice", "alice-pw", 1_000), ("bob", "bob-pw", 1_000)],
    );
    let first = ask(broker.addr, &persistent("shared-id", "alice", b"alice-pw"));
    assert!(accepted(&first), "{first:?}");
    let other = ask(broker.addr, &persistent("shared-id", "bob", b"bob-pw"));
    assert_eq!(other, refused(V5), "another user takes the session");
    let again = ask(broker.addr, &persistent("shared-id", "alice", b"alice-pw"));
    assert!(
        matches!(&again, Answer::Accepted(body) if body.first() == Some(&1)),
        "the owner resumes its session: {again:?}"
    );
}

/// A CONNECT with every option a takeover test needs: Clean Start (MQTT 5)
/// or Clean Session (3.1.1), a QoS 0 Will on `will` with payload "gone".
fn connect_with(
    version: u8,
    client: &str,
    clean: bool,
    will: Option<&str>,
    user: &str,
    password: &[u8],
) -> Vec<u8> {
    let mut flags = 0xc0;
    if clean {
        flags |= 0x02;
    }
    if will.is_some() {
        flags |= 0x04;
    }
    let mut body = Vec::new();
    field(b"MQTT", &mut body);
    body.extend_from_slice(&[version, flags, 0, 60]);
    if version == V5 {
        // Session Expiry Interval 60 s: the session outlives the connection.
        body.extend_from_slice(&[5, 0x11, 0, 0, 0, 60]);
    }
    field(client.as_bytes(), &mut body);
    if let Some(topic) = will {
        if version == V5 {
            body.push(0);
        }
        field(topic.as_bytes(), &mut body);
        field(b"gone", &mut body);
    }
    field(user.as_bytes(), &mut body);
    field(password, &mut body);
    let mut packet = vec![0x10];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    packet
}

/// Opens a connection and reads its CONNACK; the connection stays open.
fn open_connected(addr: SocketAddr, packet: &[u8]) -> TcpStream {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(packet).unwrap();
    let (first, body) = read_packet(&mut stream).expect("a CONNACK");
    assert_eq!((first, body.get(1)), (0x20, Some(&0)), "{body:02x?}");
    stream
}

/// Subscribes (MQTT 5, QoS 0) and reads the SUBACK.
fn subscribe_v5(stream: &mut TcpStream, filter: &str) {
    let mut body = vec![0, 1, 0];
    field(filter.as_bytes(), &mut body);
    body.push(0);
    let mut packet = vec![0x82];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
    assert_eq!(read_packet(stream).map(|(first, _)| first), Some(0x90));
}

/// Publishes at QoS 0 (MQTT 5).
fn publish_v5(stream: &mut TcpStream, topic: &str, payload: &[u8]) {
    let mut body = Vec::new();
    field(topic.as_bytes(), &mut body);
    body.push(0);
    body.extend_from_slice(payload);
    let mut packet = vec![0x30];
    varint(body.len(), &mut packet);
    packet.extend_from_slice(&body);
    stream.write_all(&packet).unwrap();
}

/// Another user presenting the ClientID of a CONNECTED session is refused
/// before anything happens to the incumbent: it is not disconnected, its
/// Will is not published, it still answers and still receives. MQTT 5 and
/// 3.1.1, Clean Start set or not.
#[test]
fn another_user_cannot_take_over_a_connected_session() {
    let broker = start(
        "password_file @PASSWD@\nallow_anonymous false\n",
        &[
            ("alice", "alice-pw", 1_000),
            ("bob", "bob-pw", 1_000),
            ("watch", "watch-pw", 1_000),
        ],
    );
    let mut watch = open_connected(
        broker.addr,
        &connect_with(V5, "watch", true, None, "watch", b"watch-pw"),
    );
    subscribe_v5(&mut watch, "will/#");
    let mut alice = open_connected(
        broker.addr,
        &connect_with(
            V5,
            "shared-id",
            false,
            Some("will/alice"),
            "alice",
            b"alice-pw",
        ),
    );
    subscribe_v5(&mut alice, "msg/#");
    for version in [V5, V311] {
        for clean in [false, true] {
            let answer = ask(
                broker.addr,
                &connect_with(version, "shared-id", clean, None, "bob", b"bob-pw"),
            );
            assert_eq!(
                answer,
                refused(version),
                "version {version} clean {clean}: another user's CONNECT"
            );
        }
    }
    // Alice is still connected and served.
    alice.write_all(&[0xc0, 0]).unwrap();
    assert_eq!(
        read_packet(&mut alice).map(|(first, _)| first),
        Some(0xd0),
        "the incumbent was disconnected"
    );
    publish_v5(&mut watch, "msg/a", b"hello");
    assert_eq!(
        read_packet(&mut alice).map(|(first, _)| first & 0xf0),
        Some(0x30),
        "the incumbent no longer receives"
    );
    // No Will of hers was published.
    watch
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    assert!(
        read_packet(&mut watch).is_none(),
        "the incumbent's Will was published"
    );
}
